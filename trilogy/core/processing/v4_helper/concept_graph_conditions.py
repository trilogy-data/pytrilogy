"""The concept graph's condition walk: the graph walk, its conditions and
staged labels."""

from collections import defaultdict
from collections.abc import Sequence

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import AggregateGroupingMode, Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_null_proofs import padding_disjuncts
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import filter_finer_row_args
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
    member_binding_datasources,
    probe_member_address,
)
from trilogy.core.processing.utility import walk_lineage

from .concept_graph_base import _resolved, _Walk
from .concept_graph_walk import _add_concept
from .constants import ROW_SHAPE_BARRIER_DERIVATIONS, DepthLabel
from .edges import lineage_subgraph
from .labels import (
    condition_label,
    condition_stage_of_label,
    label_scope,
    stage_condition_label,
)
from .models import ConceptAttrs
from .staged_where import cross_row_stage_args


def pinned_probe_addresses(
    environment: BuildEnvironment, datasources: Sequence[BuildDatasource]
) -> frozenset[str]:
    """Presence probes over datasource-bound (ROOT) key-group members.

    Such a probe pins side identity: it must be computed on a scan that
    physically carries the member's authored column, never derived generically
    (the complement side binds the same canonical and is non-NULL exactly where
    the probe must read NULL). Classifying them as root-like sends them into
    the ROOT scan bucket, so `plan_source` sees them in the datasource request
    and the bridge's `_datasource_renders_probe` gate pins each to its member's
    own scan. Rowset-member probes
    (no binding datasource) keep the BASIC path: their value is computed inside
    the member's rowset body."""
    out: set[str] = set()
    if not environment.scoped_join_key_groups:
        return frozenset()
    for concept in environment.concepts.values():
        if not is_presence_probe(concept.address):
            continue
        member = probe_member_address(concept.address, environment)
        if member is not None and member_binding_datasources(member, datasources):
            out.add(concept.address)
    return frozenset(out)


def scan_filter_derivations(
    conditions: list[BuildWhereClause],
    scan_filtered_roots: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """Row-wise derived WHERE args (`country` off `city`) splitting a
    scan-filtered root's groups. The WHERE applies on that root's own scan
    (`ConceptAttrs.scan_filtered`), so the scan computes them from its
    columns, as a WHERE over those columns directly would read them."""
    return frozenset(
        arg.address
        for address in scan_filtered_roots
        if (root := environment.concepts.get(address)) is not None
        for clause in conditions
        for arg in filter_finer_row_args(clause, root.grain, environment.concepts)
        if arg.derivation == Derivation.BASIC
        and not any(s.derivation in ROW_SHAPE_BARRIER_DERIVATIONS for s in arg.sources)
    )


def _arm_scopes_sourcing(
    concept: BuildConcept,
    environment: BuildEnvironment,
    attrs: dict[str, ConceptAttrs],
) -> list[str]:
    """Arm scopes under which every raw input of a WHERE argument is already
    sourced by the SELECT walk, when no blank-scope node sources one.

    A column that exists only inside a union arm (`amt` under `union(amt,
    pad)`) filters that arm's rows: the atom must land on the arm's own scan,
    so its condition-phase walk happens under the arm's scope. An input a
    blank-scope node also sources keeps the ordinary blank walk; an input no
    scope sources at all falls back to its key's arm (a property beside the
    arm's key). Empty means: walk under the blank scope as usual."""
    scopes_of: dict[str, set[str]] = defaultdict(set)
    for node_attrs in attrs.values():
        scopes_of[node_attrs.address].add(node_attrs.scope)
    shared: set[str] | None = None
    stack = [concept]
    seen: set[str] = set()
    while stack:
        current = stack.pop()
        if current.address in seen:
            continue
        seen.add(current.address)
        resolved = _resolved(current, environment)
        if resolved.lineage is not None and resolved.derivation not in (
            Derivation.ROOT,
            Derivation.UNION,
            Derivation.ROWSET,
            Derivation.CONSTANT,
        ):
            stack.extend(resolved.lineage.concept_arguments)
            continue
        if resolved.derivation == Derivation.CONSTANT:
            continue
        scopes = set(scopes_of.get(resolved.address, set()))
        # A union or rowset lives at the enclosing scope (its keys are per
        # arm / per body), so only a ROOT falls back to its key's arm.
        if not scopes and resolved.derivation == Derivation.ROOT:
            for key in sorted(resolved.keys or ()):
                scopes |= scopes_of.get(key, set())
        if not scopes or "" in scopes:
            return []
        shared = scopes if shared is None else shared & scopes
    return sorted(shared or ())


def _staged_condition_labels(
    conditions: list[BuildWhereClause],
    staged_conditions: list[BuildWhereClause] | None,
) -> dict[str, str]:
    """Map cross-row condition-arg addresses to stage-qualified condition
    labels, when this search's conditions span 2+ cross-row-hosting stages.

    The first cross-row-hosting stage present keeps the plain condition label
    (its graph is identical to the unstaged one) and each later
    cross-row-hosting stage plans under its own label. Presence is judged
    against THIS search's conditions, not the statement's stage list: a
    sub-search re-sourcing one stage's gate carries only the earlier stages'
    atoms, and its single population needs no split.

    The map is keyed by ADDRESS, so it relies on one computation never gating
    two stages; `_validate_staged_where` (parsing/v2/select_finalize/clauses.py) owns
    that invariant. Without it the later stage's label would silently answer
    for the earlier stage's gate too."""
    if not staged_conditions or len(staged_conditions) < 2:
        return {}
    present = {arg.address for clause in conditions for arg in clause.row_arguments}
    stage_args: list[tuple[int, list[BuildConcept]]] = []
    for index, clause in enumerate(staged_conditions):
        args = [a for a in cross_row_stage_args(clause) if a.address in present]
        if args:
            stage_args.append((index, args))
    if len(stage_args) < 2:
        return {}
    labels: dict[str, str] = {}
    for index, args in stage_args[1:]:
        for arg in args:
            labels[arg.address] = stage_condition_label("", index)
    return labels


def _graph_walk(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    conditions: list[BuildWhereClause],
    materialized_roots: frozenset[str],
    datasources: Sequence[BuildDatasource],
    scan_filtered_roots: frozenset[str],
) -> _Walk:
    return _Walk(
        environment=environment,
        graph=nx.DiGraph(),
        edges={},
        attrs={},
        datasources=datasources,
        materialized_roots=materialized_roots,
        datasource_addresses=frozenset(
            c.address for ds in datasources for c in ds.output_concepts
        ),
        pinned_probes=pinned_probe_addresses(environment, datasources),
        scan_computed=scan_filter_derivations(
            conditions, scan_filtered_roots, environment
        ),
        demanded=frozenset(c.address for c in mandatory_list),
        where_reads=frozenset(
            c.address for clause in conditions for c in clause.row_arguments
        ),
        null_holding_reads=frozenset(
            c.address
            for clause in conditions
            for atom in decompose_condition(clause.conditional)
            if not padding_disjuncts(atom)
            for c in atom.row_arguments
        ),
    )


def _walk_conditions(
    conditions: list[BuildWhereClause], staged_labels: dict[str, str], walk: _Walk
) -> None:
    """Outer WHERE: condition-phase label "@condition". The same concept that
    also appears in the SELECT gets a separate node here, so depth labels are
    never retro-promoted. A later `then where` stage's cross-row computation
    walks under a stage-qualified condition label instead: its input
    population differs per stage, so its lineage subtree (and its root_d1
    feeder, downstream) must not be shared across stages."""
    for clause in conditions:
        for concept in clause.concept_arguments:
            resolved = _resolved(concept, walk.environment)
            base_label = staged_labels.get(resolved.address, condition_label(""))
            # An argument sourced only inside union arms is a filter on those
            # arms' rows: walk it under each arm's scope so its atom hosts on
            # the arm's own scan (see `_arm_scopes_sourcing`).
            stage = condition_stage_of_label(base_label)
            walk_labels = [
                (
                    stage_condition_label(scope, stage)
                    if stage is not None
                    else condition_label(scope)
                )
                for scope in _arm_scopes_sourcing(
                    resolved, walk.environment, walk.attrs
                )
            ] or [base_label]
            for walk_label in walk_labels:
                _add_concept(resolved, walk, walk_label)


def _grouping(aggregate: ConceptAttrs) -> tuple:
    return (
        label_scope(aggregate.label),
        aggregate.grouping_mode,
        aggregate.grain_components,
        aggregate.aggregate_input_grain,
    )


def _walk_shown_beside_tested(conditions: list[BuildWhereClause], walk: _Walk) -> None:
    """Compute a grouping's shown aggregates where the WHERE tests one of it.

    A value tested reads every row and one shown the rows the WHERE kept: two
    names, so two groupings. Where the WHERE reads only the group's grain or
    coarser it keeps or drops a group whole and the two read the same rows, so
    the condition phase computes both and the select's group reads it through
    (`final_cover.record_twin_reuse`). Not a total: its row stands where the
    WHERE drops its one group. Nor one over another aggregate, whose inputs the
    select would still compute, or under one of its own grain, which would test
    the gate again; and then none of its grouping, which is computed either way.
    Nor in a grouping a set of the WHERE reads: that set filters what it would
    be placed on."""
    reads = [a for clause in conditions for a in clause.row_arguments]
    gates = {
        walk.node_of(c, condition_label(""))
        for c in walk_lineage(reads, descend=lambda c: c.derivation == Derivation.BASIC)
    }
    tested: set[tuple] = set()
    fed: set[tuple] = set()
    shown: dict[tuple, list[str]] = defaultdict(list)
    for nid, a in walk.attrs.items():
        if a.derivation != Derivation.AGGREGATE:
            continue
        if a.depth_label == DepthLabel.D0:
            shown[_grouping(a)].append(nid)
        else:
            (tested if nid in gates else fed).add(_grouping(a))
    for grouping, nids in shown.items():
        a = walk.attrs[nids[0]]
        if (
            grouping in tested - fed
            and a.grouping_mode == AggregateGroupingMode.STANDARD
            and a.grain_components - {ALL_ROWS_ADDRESS}
            and all(r.grain.components <= a.grain_components for r in reads)
            and not any(_nested_aggregate(nid, walk) for nid in nids)
        ):
            for nid in nids:
                concept = walk.environment.concepts[walk.attrs[nid].address]
                _add_concept(concept, walk, condition_label(a.label))


def _nested_aggregate(nid: str, walk: _Walk) -> bool:
    """`nid` reads an aggregate, or one at its own grain reads it."""
    lineage = lineage_subgraph(walk.graph, walk.edges)
    grain = walk.attrs[nid].grain_components
    return any(
        walk.attrs[n].derivation == Derivation.AGGREGATE
        for n in nx.ancestors(lineage, nid)
    ) or any(
        walk.attrs[n].derivation == Derivation.AGGREGATE
        and walk.attrs[n].grain_components == grain
        for n in nx.descendants(lineage, nid)
    )
