"""Condition placement for the v4 group graph.

The planner is intentionally side-effect free: it inspects the group graph and
returns the groups that should receive each decomposed WHERE atom. The caller is
responsible for mutating ``GroupAttrs.condition_atoms``.

Each clause's atoms are placed by `placement_atom`, which reads a
relation's hosts (`placement_relation_hosts`) and the contributor that
exposes an output FINAL cannot cover (`placement_exposing`); the scope a
placement reads is `placement_scope`, over the shared reads in
`placement_base`."""

from trilogy.core import graph as nx
from trilogy.core.enums import (
    Derivation,
)
from trilogy.core.exceptions import (
    UnresolvableQueryException,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.conditions import BoolExpr, BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    strict_fd_determines_all,
)
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.discovery_utility import _scalar_rooted, reads_one_row
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
)

from .constants import (
    FINAL_NODE_ID,
    NESTED_DEPTHS,
)
from .edges import (
    EdgeMap,
)
from .models import (
    ConceptAttrs,
    ConceptSets,
    GroupBucket,
)
from .placement_atom import _place_atom
from .placement_base import (
    _EMITS_GROUP_BY,
    ConditionPlacement,
    PlacementReason,
    _PlacementScope,
    _reads_post_merge_axis,
    _rows_filtered_by,
)
from .placement_exposing import _uncovered_exposing_output_contributor
from .placement_scope import _placement_scope
from .projection import decided_at_output_grain, iter_row_lineage, literal_producible
from .region_coverage import with_final_hosts
from .staged_where import (
    CROSS_ROW_DERIVATIONS,
    concept_is_cross_row,
    stage_computes_cross_row,
    stage_lineage_addresses,
)


def _movable_row_inputs(
    atom: BoolExpr, scope: "_PlacementScope", existence: bool = False
) -> set[str]:
    """The row inputs of an atom that may be copied onto another host, empty
    when it may not: an existence atom has a feeder to wire (a host that
    builds its own, an uncovered grouping, takes it with `existence`), and a
    probe or scoped-axis atom reads the coalesced axis that only exists
    post-merge."""
    # `existence_arguments` is truthy for a LITERAL membership too (`x in
    # ('a','b')` yields `[()]`, one empty group), so test the groups, not
    # the list: only an atom with an actual existence CONCEPT (a feeder to
    # wire) stays home.
    if any(atom.existence_arguments) and not existence:
        return set()
    row_inputs = {c.address for c in atom.row_arguments}
    if _reads_post_merge_axis(row_inputs, scope.scoped_join_member_addresses):
        return set()
    return row_inputs


def _conjunction_recompute_placements(
    clause_placements: list[ConditionPlacement], scope: "_PlacementScope"
) -> list[ConditionPlacement]:
    """Deliver every row atom of a conjunctive clause to any aggregate
    recompute host that received one of its siblings.

    A WHERE at a GROUP BY-emitting group restricts that aggregate's input
    population, and the population a select-scope aggregate must see is the
    rows passing the FULL conjunction, so every atom must apply at every
    row-reducing recompute host. Placing atoms independently can split them
    across disjoint hosts (`f = 1` on the scalar branch, the twin gate on the
    `sx` recompute, whose input rides the unfiltered condition-phase chain),
    so the recompute aggregates rows the other atom excludes. Only plain
    UPSTREAM_MOST row atoms travel: a FINAL-deferred atom was deferred because
    pre-merge filtering is wrong (post-join predicate), and probe/scoped-axis
    atoms read the coalesced axis that doesn't exist below the merge."""
    buckets = scope.buckets
    hosts: set[str] = set()
    for placement in clause_placements:
        for gid in placement.group_ids:
            bucket = buckets.get(gid)
            if (
                bucket is not None
                and bucket.derivation in _EMITS_GROUP_BY
                and bucket.depth_label not in NESTED_DEPTHS
            ):
                hosts.add(gid)
    if not hosts:
        return []
    extra: list[ConditionPlacement] = []
    for placement in clause_placements:
        if placement.reason is not PlacementReason.UPSTREAM_MOST:
            continue
        atom = placement.atom
        row_inputs = _movable_row_inputs(atom, scope)
        if not row_inputs:
            continue
        for gid in sorted(hosts - set(placement.group_ids)):
            # An atom over the host's own aggregate output is post-aggregation
            # (HAVING) and must not become a pre-filter on its input.
            if row_inputs & set(buckets[gid].primary_members):
                continue
            if not row_inputs <= scope.reachable_input(gid):
                continue
            extra.append(
                ConditionPlacement(
                    atom=atom,
                    group_ids=(gid,),
                    reason=PlacementReason.CONJUNCTION_RECOMPUTE,
                )
            )
    return extra


_COPIED_TO_UNCOVERED_GROUPINGS = (
    PlacementReason.UPSTREAM_MOST,
    PlacementReason.FINAL_SPAN_DOMAIN,
)


def _uncovered_grouping_placements(
    clause_placements: list[ConditionPlacement], scope: "_PlacementScope"
) -> list[ConditionPlacement]:
    """Copy a row atom onto every select-phase aggregate its host does not feed.

    An UPSTREAM_MOST host restricts only the rows that flow THROUGH it, but a
    flat WHERE restricts the population of every select-scope aggregate. The two
    can diverge: `count(grain(a, b) ? p)` routes through the grain projection
    while its plain `count(grain(a, b))` sibling wires the grain args directly,
    so a host elected on that projection leaves the plain count aggregating
    unfiltered rows. Aggregates already downstream of a host inherit the filter;
    ones reading the atom's inputs as their own output are HAVING and stay out.
    An atom tested on FINAL's region rows (`amount is null` keeping bucket z)
    goes to an aggregate it is not decided for (`sum(amount) by customer_id`)
    too: the aggregate filters its own input, and FINAL's stream stays whole.
    """
    buckets = scope.buckets
    environment = scope.environment
    extra: list[ConditionPlacement] = []
    for placement in clause_placements:
        at_final = FINAL_NODE_ID in placement.group_ids
        if placement.reason not in _COPIED_TO_UNCOVERED_GROUPINGS or (
            at_final and placement.reason is not PlacementReason.FINAL_SPAN_DOMAIN
        ):
            continue
        atom = placement.atom
        row_inputs = _movable_row_inputs(atom, scope, existence=True)
        if not row_inputs:
            continue
        # upstream first: a re-sum of a partial this loop filters reads it
        added: tuple[str, ...] = ()
        order = [
            g
            for g in nx.topological_sort(scope.lineage_ancestors_graph)
            if g in buckets
        ]
        for gid in order + sorted(set(buckets) - set(order)):
            bucket = buckets[gid]
            if (
                gid in placement.group_ids
                or gid not in scope.main_lineage
                or bucket.derivation not in _EMITS_GROUP_BY
                or bucket.depth_label in NESTED_DEPTHS
                or row_inputs & set(bucket.primary_members)
            ):
                continue
            ancestors = nx.ancestors(scope.lineage_ancestors_graph, gid)
            if any(host in ancestors for host in placement.group_ids):
                continue
            if added and _rows_filtered_by(gid, added, scope, {}):
                continue
            if not row_inputs <= scope.reachable_input(gid):
                continue
            # tested on FINAL's rows, the atom reaches an aggregate it is not
            # decided for only here; one it is decided for reads every row
            if at_final and _atom_decided_for(
                atom, _bucket_concepts(bucket, environment), environment
            ):
                continue
            added += (gid,)
            extra.append(
                ConditionPlacement(
                    atom=atom,
                    group_ids=(gid,),
                    reason=PlacementReason.UNCOVERED_GROUPING_HOST,
                )
            )
    return extra


def _bucket_concepts(
    bucket: GroupBucket, environment: BuildEnvironment
) -> list[BuildConcept]:
    return [
        environment.concepts[m]
        for m in bucket.primary_members
        if m in environment.concepts
    ]


def _atom_decided_for(
    atom: BoolExpr, aggregates: list[BuildConcept], environment: BuildEnvironment
) -> bool:
    """A row atom tested after `aggregates` keeps exactly the rows it would
    have kept before them: each aggregate's grain determines every row value it
    reads. An aggregate it reads is computed apart from theirs and a stored
    scalar is the same on every row, but a row value beside one
    (`count(x) by * > pop`) still picks their input rows."""
    return all(
        decided_at_output_grain(c.address, aggregates, environment)
        for c in atom.row_arguments
        if not (_crosses_outer_aggregate(c) or reads_one_row(c))
    )


def _staged_precondition_placements(
    staged_conditions: list[BuildWhereClause], scope: "_PlacementScope"
) -> list[ConditionPlacement]:
    """Deliver earlier `then where` stages' row atoms as input filters on the
    groups computing a later stage's aggregates/windows.

    A flat WHERE deliberately gives every cross-row atom a pristine scan (its
    conjuncts do not filter each other); a staged chain declares the opposite
    for cross-stage pairs: stage N's computations see only rows passing stages
    1..N-1. The atom lands on the computation's ROOT_D1 feeder scan(s) when it
    has them; ROOT re-planning then sources the atom's columns (and can admit
    a `complete where`-matching datasource) and anything downstream of the scan
    (including a window) computes over the filtered rows. A host with no
    ROOT_D1 feeder (e.g. fed by a rowset boundary) takes the atom directly and
    the strategy builder's pre-filter peel applies it below the computation.

    An existence atom travels like any other: its subquery becomes a semi-join
    feeder on the scan, the same one it would have become at the row gate. A
    CROSS-ROW earlier atom travels too: the host's stage plans under a
    stage-qualified condition label, so its feeder is private to the stage,
    and the feeder's ROOT re-plan applies an aggregate/window condition the
    same way a flat `where sum(z) by x > 5 select id` does, with the gate
    re-sourced standalone and semi-joined back on its grain. What a cross-row
    atom CANNOT do is ride a direct host with no feeder: the host's input has
    no per-row gate value to compare, so that is a typed error rather than a
    silently dropped bound. Two exclusions remain, both because the atom does
    not mean what it says at the host's input: probe/scoped-axis atoms read an
    axis that only exists post-merge, and an atom over the host's OWN output
    is a gate, which becoming a pre-filter would change."""
    extra: list[ConditionPlacement] = []
    earlier_atoms: list[BoolExpr] = []
    for clause in staged_conditions:
        # A scalar stage is an ordinary conjunct of the combined gate, applied
        # once at the end; only a stage that computes across rows has inputs
        # for the earlier stages to bound.
        if earlier_atoms and stage_computes_cross_row(clause):
            for host in _stage_hosts(clause, scope.buckets):
                extra.extend(_host_preconditions(host, earlier_atoms, scope))
        earlier_atoms.extend(decompose_condition(clause.conditional))
    return extra


def _stage_hosts(
    clause: BuildWhereClause, buckets: dict[str, GroupBucket]
) -> list[str]:
    """The groups computing a stage's aggregates/windows."""
    stage_addrs = stage_lineage_addresses(clause)
    return sorted(
        gid
        for gid, b in buckets.items()
        if b.derivation in CROSS_ROW_DERIVATIONS
        and b.depth_label in NESTED_DEPTHS
        and stage_addrs & set(b.primary_members)
    )


def _host_preconditions(
    host: str, earlier_atoms: list[BoolExpr], scope: "_PlacementScope"
) -> list[ConditionPlacement]:
    """The earlier stages' atoms placed on `host`'s ROOT_D1 feeders, or on
    `host` itself when it has none."""
    feeders = sorted(nx.ancestors(scope.group_graph, host) & scope.d1_root_ids)
    targets = feeders or [host]
    host_outputs = set(scope.buckets[host].primary_members)
    extra: list[ConditionPlacement] = []
    for atom in earlier_atoms:
        row_inputs = {c.address for c in atom.row_arguments}
        if not row_inputs or _reads_post_merge_axis(
            row_inputs, scope.scoped_join_member_addresses
        ):
            continue
        if row_inputs & host_outputs:
            continue
        atom_cross_row = any(concept_is_cross_row(c) for c in atom.row_arguments)
        if atom_cross_row and not feeders:
            raise UnresolvableQueryException(
                "`then where` stage bound "
                f"{atom} computes across rows, but the later "
                f"stage's computation host {host} has no "
                "re-plannable feeder scan to apply it on; "
                "write the later stage's computation as an "
                "inline filter instead"
            )
        for gid in targets:
            # A ROOT_D1 feeder re-plans from datasources, so it can
            # source atom columns it does not yet carry; a direct
            # host cannot, so require reachability there.
            if gid == host and not row_inputs <= scope.reachable_input(gid):
                continue
            extra.append(
                ConditionPlacement(
                    atom=atom,
                    group_ids=(gid,),
                    reason=PlacementReason.STAGE_PRECONDITION,
                )
            )
    return extra


def _clause_placements(
    clause: BuildWhereClause,
    placements: list[ConditionPlacement],
    scope: _PlacementScope,
) -> None:
    """Append one clause's placements to `placements`, which the clause's
    own steps read back from its start."""
    clause_start = len(placements)
    for atom in decompose_condition(clause.conditional):
        placements.extend(_place_atom(atom, scope))
    placements[:] = with_final_hosts(
        scope.group_graph,
        scope.group_edges,
        scope.buckets,
        placements,
        frozenset(c.address for c in scope.mandatory_list),
        scope.environment,
    )
    placements.extend(_uncovered_grouping_placements(placements[clause_start:], scope))
    placements[clause_start:] = _drop_covered_final_reapplies(
        placements[clause_start:], scope
    )
    placements.extend(
        _conjunction_recompute_placements(placements[clause_start:], scope)
    )


def plan_condition_placements(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    buckets: dict[str, GroupBucket],
    conditions: list[BuildWhereClause],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    keyspace: Keyspace,
    scoped_join_key_groups: dict[str, set[str]] | None = None,
    concept_attrs: dict[str, ConceptAttrs] | None = None,
    statement_relation_addresses: frozenset[str] = frozenset(),
    staged_conditions: list[BuildWhereClause] | None = None,
    sets: ConceptSets | None = None,
) -> list[ConditionPlacement]:
    """Return where each decomposed condition atom should be injected, reading
    what each group carries off the stated `sets`."""
    scope = _placement_scope(
        group_graph,
        group_edges,
        buckets,
        conditions,
        mandatory_list,
        environment,
        keyspace,
        scoped_join_key_groups or {},
        concept_attrs,
        statement_relation_addresses,
        sets,
    )
    placements: list[ConditionPlacement] = []
    for clause in conditions:
        _clause_placements(clause, placements, scope)
    if staged_conditions:
        placements.extend(_staged_precondition_placements(staged_conditions, scope))
    placements.extend(_pin_input_placements(placements, scope))
    _check_final_atoms_precede_aggregates(placements, scope)
    return placements


def _drop_covered_final_reapplies(
    clause_placements: list[ConditionPlacement], scope: _PlacementScope
) -> list[ConditionPlacement]:
    """A FINAL re-application stands for the contributors the upstream-most
    host left unfiltered. Once the atom is copied onto each of them, every
    output arrives filtered, and re-reading the atom's row inputs at FINAL
    would only join a group FINAL has no key for."""
    out: list[ConditionPlacement] = []
    for placement in clause_placements:
        if placement.reason is PlacementReason.FINAL_UNCOVERED_CONTRIBUTOR:
            atom = placement.atom
            hosts = tuple(
                gid
                for other in clause_placements
                if other.atom is atom
                and other.reason
                in (
                    PlacementReason.UPSTREAM_MOST,
                    PlacementReason.UNCOVERED_GROUPING_HOST,
                )
                for gid in other.group_ids
                if gid != FINAL_NODE_ID
            )
            if not _uncovered_exposing_output_contributor(hosts, atom, scope):
                continue
        out.append(placement)
    return out


def _pin_input_placements(
    placements: list[ConditionPlacement], scope: _PlacementScope
) -> list[ConditionPlacement]:
    """Copy a row atom onto the scans the pin is evaluated over when it keeps
    or drops an anchor's rows whole: keyed within the anchors, or hosted on the
    select's own row stream (no scan of the pin) carrying them and reading
    nothing the target scan reads. The pin meets the select's rows on its
    anchors (`grain_pin`), so it needs no anchor the atom drops, and the scan
    reads the anchors' own rows (an anchor whose many-valued path is empty
    keeps its padded value) and the binding the atom selects."""
    hosts = {
        gid: anchors
        for gid, anchors in scope.pin_sealed_relatable.items()
        if scope.buckets[gid].derivation == Derivation.ROOT
        and anchors & scope.group_members[gid]
    }
    if not hosts:
        return []
    extra: list[ConditionPlacement] = []
    for placement in placements:
        if placement.reason is not PlacementReason.UPSTREAM_MOST:
            continue
        atom = placement.atom
        row_inputs = {c.address for c in atom.row_arguments}
        if not row_inputs or any(atom.existence_arguments):
            continue
        if scope.reads_pin(row_inputs) or any(
            is_presence_probe(addr) for addr in row_inputs
        ):
            continue
        if any(addr not in scope.attrs_by_address for addr in row_inputs):
            continue
        for gid, anchors in hosts.items():
            if gid in placement.group_ids:
                continue
            if strict_fd_determines_all(scope.environment, anchors, row_inputs) or (
                not row_inputs & scope.group_members[gid]
                and any(
                    h not in scope.pin_sealed_relatable
                    and anchors <= scope.group_members[h]
                    for h in placement.group_ids
                )
            ):
                extra.append(
                    ConditionPlacement(
                        atom=atom,
                        group_ids=(gid,),
                        reason=PlacementReason.PIN_INPUT,
                    )
                )
    return extra


def _crosses_outer_aggregate(concept: BuildConcept) -> bool:
    """Whether ``concept``'s lineage in THIS statement crosses an aggregate."""
    return any(
        isinstance(c.lineage, BuildAggregateWrapper) for c in iter_row_lineage(concept)
    )


def _unseen(
    hosts: set[str], aggregates: list[BuildConcept], scope: _PlacementScope
) -> list[BuildConcept]:
    """The aggregates no host of an atom filters. Every host but a `x ? c`
    group filters the select's rows, which they all read; that one filters the
    values of its own readers alone."""
    filters = {
        gid for gid in hosts if scope.buckets[gid].derivation == Derivation.FILTER
    }
    if not hosts:
        return aggregates
    if filters != hosts:
        return []
    readers = set().union(*(nx.descendants(scope.lineage_only, g) for g in filters))
    seen = {m for gid in readers | filters for m in scope.group_members.get(gid, ())}
    return [c for c in aggregates if c.address not in seen]


def _check_final_atoms_precede_aggregates(
    placements: list[ConditionPlacement],
    scope: _PlacementScope,
) -> None:
    """A row atom hosted only at FINAL filters the aggregates' outputs, not
    their inputs: right only when each aggregate output's grain determines what
    the atom reads. Otherwise the aggregate never saw the WHERE, a wrong answer
    no later pass can repair. A keyed aggregate over literals or grain-()
    roots alone is exempt: its value is the same on every row a WHERE keeps. A
    host under one aggregate does not filter another beside it (`_unseen`). An atom over grain-()
    roots alone keeps every row or none, so the rows it leaves were all
    aggregated."""
    environment = scope.environment
    aggregates = [
        c
        for c in scope.mandatory_list
        if _crosses_outer_aggregate(c)
        and not (literal_producible(c) or _scalar_rooted(c))
    ]
    if not aggregates:
        return
    hosts: dict[str, set[str]] = {}
    for p in placements:
        hosts.setdefault(str(p.atom), set()).update(p.group_ids)
    for placement in placements:
        args = placement.atom.row_arguments
        if args and all(_scalar_rooted(c) for c in args):
            continue
        unseen = _unseen(
            hosts[str(placement.atom)] - {FINAL_NODE_ID}, aggregates, scope
        )
        if not unseen or _atom_decided_for(placement.atom, unseen, environment):
            continue
        undecided = sorted(
            c.address
            for c in placement.atom.row_arguments
            if not decided_at_output_grain(c.address, unseen, environment)
        )
        raise UnresolvableQueryException(
            f"WHERE atom {placement.atom} reads {undecided} but could only "
            f"be placed after the aggregates {[c.address for c in unseen]} "
            f"({placement.reason.value}); they would never see it."
        )
