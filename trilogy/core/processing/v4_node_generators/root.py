"""ROOT generator: pick or join datasources for requested concepts."""

from dataclasses import dataclass
from typing import NamedTuple, cast

from trilogy.core.enums import Derivation, Granularity, Purpose
from trilogy.core.exceptions import UnresolvableQueryException
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_utility import (
    and_optional,
    split_where,
    where_of,
)
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.nodes import SelectNode, StrategyNode
from trilogy.core.processing.v4_helper.condition_injection import (
    ConditionSources,
    condition_row_args,
    has_existence_args,
    inject_condition_at_node,
    split_existence_atoms,
)
from trilogy.core.processing.v4_helper.gate_members import (
    defaults_a_lacking_member,
    gated_members,
)
from trilogy.core.processing.v4_helper.history import V4History
from trilogy.core.processing.v4_helper.projection import lineage_existence_only
from trilogy.core.processing.v4_helper.source_planning import plan_source
from trilogy.core.processing.v4_helper.source_request import SourceRequest
from trilogy.core.processing.v4_helper.source_summary_rows import filters_above_a_resum
from trilogy.core.processing.v4_helper.staged_where import (
    concept_is_cross_row,
    hosting_stage_index,
)

from .aggregate import outputs_with_scoped_join_mates
from .common import search_parent


def _outputs_with_grain_keys(
    outputs: list[BuildConcept],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    addresses: set[str] = set()
    for concept in outputs:
        addresses.add(concept.address)
        # A lineage-existence arg (the RHS of `auto flag <- a in b`) feeds the
        # concept through a side-channel subselect, never its row identity;
        # demanding it as a row output here joins an unrelated model into the
        # stream (a disconnected-model cartesian for the derived-membership
        # flag, whose authored keys include the RHS).
        existence = lineage_existence_only(concept)
        if concept.grain is not None:
            addresses.update(set(concept.grain.components) - existence)
        # a key's `keys` are the facts binding it, not its identity
        if concept.purpose != Purpose.KEY:
            addresses.update((concept.keys or set()) - existence)
    return [
        environment.concepts[address]
        for address in sorted(addresses)
        if address in environment.concepts
    ]


def _condition_source_search_outputs(
    row_args: list[BuildConcept], environment: BuildEnvironment
) -> list[BuildConcept]:
    if _condition_source_uses_aggregate_contract(row_args):
        addresses = {c.address for c in row_args}
        for concept in row_args:
            if concept.grain is not None:
                addresses.update(concept.grain.components)
        return [
            environment.concepts[address]
            for address in sorted(addresses)
            if address in environment.concepts
        ]
    return _outputs_with_grain_keys(row_args, environment)


def _condition_source_uses_aggregate_contract(
    row_args: list[BuildConcept],
) -> bool:
    """Aggregates, and one-row values beside them: neither needs a key of the
    rows it gates beyond its own grain."""
    return any(c.derivation == Derivation.AGGREGATE for c in row_args) and all(
        c.derivation == Derivation.AGGREGATE or c.granularity == Granularity.SINGLE_ROW
        for c in row_args
    )


def _with_condition_source_join_keys(
    outputs: list[BuildConcept],
    conditions: BuildWhereClause,
    environment: BuildEnvironment,
) -> tuple[list[BuildConcept], list[BuildConcept]]:
    """Widen the row scan by the grain of every aggregate gate ROOT must
    re-source as a feeder, and return the keys the scan cannot bind but a
    projection over it computes.

    The feeder is a standalone plan merged back onto this node on the gate's
    grain (its rejoin plan), so a gate keyed by a dimension the outputs never
    demand (`where sum(val) by cat > 10 select id`) needs that key on the scan,
    or the merge degrades to a cross join and the gate stops filtering rows. The keys come
    back hidden, so this only adds join columns, never projected ones. A `by *`
    gate has no grain and is genuinely keyless; it stays a cross join.

    A row-level derived key (`count(id) by genus`, `genus <- case ...
    raw_species`) is no scan column: the scan carries its row inputs and
    `_derive_join_keys` computes it on top.
    """
    produced = {concept.address for concept in outputs}
    row_args = [
        concept
        for concept in condition_row_args(conditions)
        if concept.address not in produced
    ]
    if not _condition_source_uses_aggregate_contract(row_args):
        return outputs, []
    keys = [
        environment.concepts[address]
        for address in sorted(
            {
                address
                for concept in row_args
                if concept.grain is not None
                for address in concept.grain.components
            }
            - produced
        )
        if address in environment.concepts
    ]
    derived = [k for k in keys if k.derivation == Derivation.BASIC and k.lineage]
    scanned = [k for k in keys if k not in derived]
    scan_addresses = produced | {k.address for k in scanned}
    for key in derived:
        for arg in _row_inputs(key):
            if arg.address not in scan_addresses:
                scan_addresses.add(arg.address)
                scanned.append(arg)
    return outputs + scanned, derived


def _row_inputs(concept: BuildConcept) -> list[BuildConcept]:
    """The non-BASIC concepts a BASIC derivation reads, through nested BASICs."""
    assert concept.lineage is not None
    out: list[BuildConcept] = []
    for arg in concept.lineage.concept_arguments:
        if arg.derivation == Derivation.BASIC and arg.lineage:
            out.extend(_row_inputs(arg))
        else:
            out.append(arg)
    return out


def _derive_join_keys(
    node: StrategyNode, keys: list[BuildConcept], environment: BuildEnvironment
) -> StrategyNode:
    if not keys:
        return node
    return SelectNode(
        input_concepts=list(node.output_concepts),
        output_concepts=list(node.output_concepts) + keys,
        environment=environment,
        parents=[node],
        partial_concepts=list(node.partial_concepts),
    )


def _staged_precondition_clauses(
    staged_conditions: list[BuildWhereClause] | None,
    row_args: list[BuildConcept],
) -> list[BuildWhereClause]:
    """Earlier `then where` stages' atoms for a cross-row arg being re-sourced.

    The staged contract says a stage's aggregate/window computes over only the
    rows passing the stages before it. The group graph delivers that bound to
    the host's feeder scan, but a re-sourced copy (this ROW branch) plans in a
    sub-search where the host is the search output itself (outside the
    delivery pass's D1 reach), so the bound must ride the sub-search's own
    WHERE. Existence atoms among the bounds are hosted like any other
    membership (the strategy builder wires their set), and a
    cross-row atom (an earlier stage's own gate) becomes an ordinary
    condition-phase gate of the sub-search, re-sourced there with ITS stage
    bounds through this same function, one recursion level down."""
    if not staged_conditions:
        return []
    stage_index = hosting_stage_index(staged_conditions, row_args)
    if not stage_index:
        return []
    prior = where_of(
        atom
        for clause in staged_conditions[:stage_index]
        for atom in decompose_condition(clause.conditional)
    )
    return [prior] if prior is not None else []


def _inheritable_atoms(
    preexisting_conditions: BuildWhereClause | None,
    request: list[BuildConcept],
) -> list[BuildWhereClause]:
    """The ancestor atoms a condition-source sub-search must re-apply.

    ROOT re-sources from datasources rather than from `parents`, so a derived
    row arg it re-plans is rebuilt from unfiltered rows: an atom an ancestor
    group applied is genuinely absent, and dropping it loses the filter
    outright (`where key is not null and sum(x) by key > 0` rebuilds the
    aggregate over NULL keys too, and the NULL group survives the outer join to
    the dimension).

    Only atoms expressible on what is being re-planned may come along. An atom
    over the request's own concepts (the derived args and their grain keys)
    selects which GROUPS exist and cannot change any group's value. An atom over
    any other row column narrows the aggregate's INPUT, which is exactly the
    scope-narrowing the population/select dual-scope split exists to prevent: a
    population-only `sum(z) by x` gated beside `where f = 1` must still see
    every row.
    """
    if preexisting_conditions is None:
        return []
    available = {concept.address for concept in request}
    available |= {alias for concept in request for alias in concept.pseudonyms}
    keep = [
        atom
        for atom in decompose_condition(preexisting_conditions.conditional)
        if not has_existence_args(atom)
        and all(arg.address in available for arg in atom.row_arguments)
    ]
    clause = where_of(keep)
    return [clause] if clause is not None else []


def _resolve_root_condition_sources(
    node: StrategyNode,
    conditions: BuildWhereClause,
    environment: BuildEnvironment,
    g,
    history: V4History,
    preexisting_conditions: BuildWhereClause | None = None,
    staged_conditions: list[BuildWhereClause] | None = None,
) -> tuple[ConditionSources, PlannedPairs | None]:
    """ROOT's fork of `condition_sources.resolve_row_sources`.

    It forks where re-sourcing from datasources demands it: the search is
    widened to the args' grain keys, seeded with the node's own row identity as
    a correlation, and re-applies the ancestor atoms the rows it re-plans never
    saw (`_inheritable_atoms`). The generic path's un-hide step has no analogue
    because demanding those keys as mandatory outputs stops them being hidden
    in the first place.

    Existence args are not sourced here at all: a ROOT is a group-graph
    build, and the graph holds the set's lineage. The strategy builder wires
    the built provider onto the node that hosts the atom.

    Each row source comes back with its rejoin keys, as the plan of the merge
    that joins the sources onto `node`.
    """
    sources = ConditionSources()
    rejoins: list[frozenset[str]] = []
    v4_history = cast(V4History, history)
    produced = {concept.address for concept in node.usable_outputs}
    row_args = [
        concept
        for concept in condition_row_args(conditions)
        if concept.address not in produced
    ]
    if row_args:
        sources.row_concepts = row_args
        for partition in _stage_partitions(staged_conditions, row_args):
            row_node, keys = _resolve_row_arg_source(
                node,
                partition,
                environment,
                g,
                v4_history,
                preexisting_conditions,
                staged_conditions,
                conditions,
            )
            sources.row_parents.append(row_node)
            rejoins.append(keys)
    return sources, (
        PlannedPairs.star(node, list(zip(sources.row_parents, rejoins)))
        if rejoins
        else None
    )


def _stage_partitions(
    staged_conditions: list[BuildWhereClause] | None,
    row_args: list[BuildConcept],
) -> list[list[BuildConcept]]:
    """Group condition row args by the `then where` stage that computes them.

    One search cannot re-source two stages' gates: each stage's cross-row value
    is defined over a different population, and a search carries one set of
    bounds. Batched together they resolve to a single hosting stage, which for
    a mixed batch is stage 1 (no bounds at all), so the later stage's gate
    silently re-computes over unfiltered rows. Splitting is confined to that
    case: a batch spanning fewer than two stages keeps its single search."""
    if not staged_conditions:
        return [row_args]
    by_stage: dict[int | None, list[BuildConcept]] = {}
    for arg in row_args:
        by_stage.setdefault(hosting_stage_index(staged_conditions, [arg]), []).append(
            arg
        )
    staged = sorted(stage for stage in by_stage if stage is not None)
    if len(staged) < 2:
        return [row_args]
    # Unstaged args (ordinary row columns) come last in their own search; they
    # carry no stage bound, which is what they had inside the shared batch.
    return [by_stage[stage] for stage in staged] + (
        [by_stage[None]] if None in by_stage else []
    )


def _resolve_row_arg_source(
    node: StrategyNode,
    row_args: list[BuildConcept],
    environment: BuildEnvironment,
    g,
    v4_history: V4History,
    preexisting_conditions: BuildWhereClause | None,
    staged_conditions: list[BuildWhereClause] | None,
    conditions: BuildWhereClause,
) -> tuple[StrategyNode, frozenset[str]]:
    """Re-source one group of condition row args from datasources, with the
    keys it rejoins `node` on: what it was searched for beside the args (an
    aggregate's grain, a row arg's keys) and the node's identity it was
    correlated on."""
    row_search = _condition_source_search_outputs(row_args, environment)
    # This source is rejoined to `node` on its keys and this correlation
    # (its rejoin plan), so it must carry the node's OWN row identity or the
    # rejoin silently coarsens: `where supplier.nation.region.name = 'EUROPE'` beside an
    # aggregate sourced region at (region, part) grain and rejoined on part
    # alone, asking "does this part have SOME European supplier" instead of
    # "is THIS supplier European". Identity is the node's grain, or the KEY
    # concepts it outputs when it has none yet (a freshly sourced ROOT
    # scan). Best-effort: an identity the row source cannot bind must not
    # cost us the filter entirely, so retry without it.
    seeded = {c.address for c in row_search}
    identity = set(node.grain.components) if node.grain else set()
    identity |= {c.address for c in node.output_concepts if c.purpose == Purpose.KEY}
    aggregate_only = _condition_source_uses_aggregate_contract(row_args)
    correlation = (
        []
        if aggregate_only
        else [
            environment.concepts[address]
            for address in sorted(identity - seeded)
            if address in environment.concepts
        ]
    )
    inherited = _inheritable_atoms(preexisting_conditions, row_search + correlation)
    # A staged (`then where`) chain's cross-row arg must be re-sourced with
    # its stage bound applied; without it the re-sourced copy computes
    # over unfiltered rows and silently replaces the bounded one the group
    # graph planned.
    inherited = inherited + _staged_precondition_clauses(staged_conditions, row_args)
    # Completing a key the aggregate's input binds partially only adds members
    # it has no row of: NULL, as the rejoin pads them, short of a default.
    complete_partials = not aggregate_only
    if aggregate_only:
        complete_partials = defaults_a_lacking_member(row_args, environment)
        inherited = inherited + gated_members(row_args, conditions, environment)
    row_node = search_parent(
        row_search + correlation,
        environment,
        v4_history,
        g,
        depth=1,
        conditions=inherited,
        complete_partials=complete_partials,
        staged_conditions=staged_conditions,
    )
    if correlation and row_node is None:
        correlation = []
        row_node = search_parent(
            row_search,
            environment,
            v4_history,
            g,
            depth=1,
            conditions=inherited,
            complete_partials=complete_partials,
            staged_conditions=staged_conditions,
        )
    if row_node is None:
        raise UnresolvableQueryException(
            "Could not resolve condition row arguments "
            f"{[c.address for c in row_args]}"
        )
    args = {c.address for c in row_args}
    return row_node, frozenset(
        c.address for c in row_search + correlation if c.address not in args
    )


def _aggregate_gate(atom: BoolExpr) -> bool:
    """A cross-row gate: an atom with an aggregate-derived argument needs a
    feeder merge; the rest can ride the row scan itself."""
    return any(arg.derivation == Derivation.AGGREGATE for arg in atom.row_arguments)


def _conjoin(
    clause: BuildWhereClause, other: BuildWhereClause | None
) -> BuildWhereClause:
    if other is None:
        return clause
    return BuildWhereClause(
        conditional=and_optional(clause.conditional, other.conditional)
    )


@dataclass(frozen=True)
class _RootScan:
    """What every source request of one ROOT build shares."""

    environment: BuildEnvironment
    graph: ReferenceGraph
    history: V4History
    complete_partials: bool
    arm_local: bool
    holders: list[StrategyNode]


def _scan(
    scan: _RootScan,
    outputs: list[BuildConcept],
    conditions: BuildWhereClause | None,
    deferred: BuildWhereClause | None = None,
) -> StrategyNode | None:
    return plan_source(
        SourceRequest(
            outputs=outputs,
            environment=scan.environment,
            graph=scan.graph,
            history=scan.history,
            conditions=conditions,
            deferred_conditions=deferred,
            complete_partials=scan.complete_partials,
            arm_local=scan.arm_local,
            holders=scan.holders,
        )
    )


class _FallbackScan(NamedTuple):
    """A conditioned fallback's scan: its outputs (derived join keys
    included), the conditions left to inject over it, and those it applied."""

    node: StrategyNode
    outputs: list[BuildConcept]
    conditions: BuildWhereClause
    scanned: BuildWhereClause | None


def _gated_scan(
    scan: _RootScan,
    grain_outputs: list[BuildConcept],
    row_conditions: BuildWhereClause | None,
    existence_conditions: BuildWhereClause | None,
) -> _FallbackScan | None:
    """A cross-row gate (`sum(x) by k > 0`) is what sent the conditioned
    request to this fallback; the plain row atoms beside it still belong
    on the row scan, so only the gates go to the feeder merge. The scan
    is then widened by the gates' keys alone: judged on the mixed clause,
    the widening declines and the gate feeder, planned with no row
    correlation, has nothing to join back on."""
    row_atoms, gates = split_where(row_conditions, _aggregate_gate)
    if row_atoms is None or gates is None:
        return None
    outputs, derived = _with_condition_source_join_keys(
        grain_outputs, gates, scan.environment
    )
    node = _scan(scan, outputs, row_atoms, gates)
    if node is None:
        return None
    conditions = _conjoin(gates, existence_conditions)
    node = _derive_join_keys(node, derived, scan.environment)
    return _FallbackScan(node, outputs + derived, conditions, row_atoms)


def _deferred_scan(
    scan: _RootScan,
    grain_outputs: list[BuildConcept],
    conditions: BuildWhereClause,
) -> _FallbackScan | None:
    outputs, derived = _with_condition_source_join_keys(
        grain_outputs, conditions, scan.environment
    )
    node = _scan(scan, outputs, None, conditions)
    if node is None:
        return None
    node = _derive_join_keys(node, derived, scan.environment)
    return _FallbackScan(node, outputs + derived, conditions, None)


def _conditioned_fallback(
    scan: _RootScan,
    outputs: list[BuildConcept],
    membership_args: list[BuildConcept],
    row_conditions: BuildWhereClause | None,
    existence_conditions: BuildWhereClause | None,
    conditions: BuildWhereClause,
    preexisting_conditions: BuildWhereClause | None,
    staged_conditions: list[BuildWhereClause] | None,
) -> StrategyNode | None:
    """The conditioned request planned to nothing: scan the outputs' grain and
    inject the conditions over it."""
    environment = scan.environment
    # A cross-row membership arg (`sum(x) by g in v`) is no scan column:
    # demanded here, the scan plans to nothing and the group (with its
    # WHERE) drops; it is re-sourced as a feeder like any other gate arg.
    grain_outputs = _outputs_with_grain_keys(
        outputs + [c for c in membership_args if not concept_is_cross_row(c)],
        environment,
    )
    fallback = _gated_scan(scan, grain_outputs, row_conditions, existence_conditions)
    if fallback is None:
        fallback = _deferred_scan(scan, grain_outputs, conditions)
    if fallback is None or filters_above_a_resum(
        fallback.conditions, fallback.node, environment
    ):
        return None
    node = fallback.node
    sources, planned = _resolve_root_condition_sources(
        node,
        fallback.conditions,
        environment,
        scan.graph,
        scan.history,
        preexisting_conditions,
        staged_conditions=staged_conditions,
    )
    hidden = {concept.address for concept in fallback.outputs} - {
        concept.address for concept in outputs
    }
    return inject_condition_at_node(
        node,
        fallback.conditions,
        fallback.outputs,
        environment=environment,
        sources=sources,
        input_concepts=list(node.output_concepts) + sources.row_concepts,
        condition_on_merge=bool(sources.row_parents),
        hidden_concepts=hidden or None,
        combine_existing=False,
        planned_pairs=planned,
        applied=fallback.scanned.conditional if fallback.scanned else None,
    )


def _existence_host(
    node: StrategyNode,
    outputs: list[BuildConcept],
    inner_outputs: list[BuildConcept],
    existence_conditions: BuildWhereClause,
    environment: BuildEnvironment,
) -> StrategyNode:
    """The host of an existence gate no row parent feeds: the sourced node
    itself where it can carry it, else a wrapper over it."""
    node_addresses = {c.address for c in node.output_concepts}
    feeder_addresses = {
        c.address for group in existence_conditions.existence_arguments for c in group
    }
    extra = {c.address for c in inner_outputs} - {c.address for c in outputs}
    if not node.force_group and not (node_addresses & feeder_addresses) and not extra:
        # Host the existence gate ON the sourced node rather than in a
        # pass-through wrapper: the wrapper is what predicate pushdown
        # would otherwise collapse, and the join-upgrade pass can only
        # prove a preserved dim join INNER when the rejecting WHERE and
        # the join render in the same select. Gated to sets fully disjoint
        # from the row stream (a shared address makes node resolution
        # treat the feeder as a row parent and fan the scan) and to
        # memberships whose row args are all demanded outputs (a hidden
        # extra breaks downstream input validation). The copy keeps a
        # history-cached result intact for its other consumers.
        gated = node.copy()
        gated.conditions = and_optional(
            gated.conditions, existence_conditions.conditional
        )
        gated.rebuild_cache()
        return gated
    # The wrapper is a merge side: a coalescing scoped-join member the
    # sourced node carries (a membership row arg that is also the
    # authored `union join` axis) must stay visible, or join inference
    # above pairs nothing and cross-joins the sides.
    return SelectNode(
        input_concepts=list(node.output_concepts),
        output_concepts=outputs_with_scoped_join_mates(
            list(outputs), [node], environment
        ),
        environment=environment,
        parents=[node],
        partial_concepts=list(node.partial_concepts),
        conditions=existence_conditions.conditional,
    )


def gen_root(
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
    conditions: BuildWhereClause | None = None,
    *,
    preexisting_conditions: BuildWhereClause | None = None,
    complete_partials: bool = True,
    history: V4History,
    g,
    staged_conditions: list[BuildWhereClause] | None = None,
    arm_local: bool = False,
) -> StrategyNode | None:
    """Source ROOT concepts through the v4 source planner.

    An existence atom (`x IN <subselect>`) is hosted on the sourced node, or
    on a wrapper over it; the set's feeder is not sourced here but wired onto
    the host after the build (`existence_wiring._wire_existence`)."""
    row_conditions, existence_conditions = split_existence_atoms(conditions)

    output_addresses = {c.address for c in outputs}
    membership_args = [
        arg
        for arg in condition_row_args(existence_conditions)
        if arg.address not in output_addresses
    ]
    inner_outputs = list(outputs) + membership_args
    scan = _RootScan(environment, g, history, complete_partials, arm_local, parents)

    # a cross-row arg beside a membership (`count(x) by g != 3 or k in S`) is
    # no scan column: it is a gate, fed and joined back like one
    node = (
        None
        if any(concept_is_cross_row(arg) for arg in membership_args)
        else _scan(scan, inner_outputs, row_conditions)
    )
    if node is None and conditions is not None:
        return _conditioned_fallback(
            scan,
            outputs,
            membership_args,
            row_conditions,
            existence_conditions,
            conditions,
            preexisting_conditions,
            staged_conditions,
        )
    if node is None or existence_conditions is None:
        return node

    # The set's feeder is the group graph's, wired onto the host after the
    # build (`existence_wiring._wire_existence`); the host is decided here.
    sources, planned = _resolve_root_condition_sources(
        node, existence_conditions, environment, g, history
    )
    if not sources.row_parents:
        return _existence_host(
            node, outputs, inner_outputs, existence_conditions, environment
        )
    return inject_condition_at_node(
        node,
        existence_conditions,
        list(outputs),
        environment=environment,
        sources=sources,
        input_concepts=list(node.output_concepts),
        combine_existing=False,
        planned_pairs=planned,
    )
