"""Stage 1: walk every mandatory concept (and condition input) back to its
roots and produce a DAG of concept-level lineage + d1->d0 constraint edges.

For each concept added, an upstream-fetcher (dispatched on
`concept.derivation`) decides what additional concepts the input CTE for
this node must contain. The default fetcher returns
`lineage.concept_arguments`, the parents the expression directly consumes.
Specialized fetchers (AGGREGATE, FILTER, WINDOW, SUBSELECT) add
row-identity concepts that aren't visible from the lineage walk alone:
property keys, grain components, partition keys. Everything the fetcher
returns gets an `EdgeKind.LINEAGE` edge: an aggregate's grain keys aren't
optional metadata, they're what keeps row identity intact through the SUM.
"""

from collections import defaultdict
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import cached_property

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS, GRAIN_SEPARATOR
from trilogy.core.domain_graph import DomainEdge, EdgeScope, derived_key_inputs
from trilogy.core.enums import (
    AggregateGroupingMode,
    Derivation,
    FunctionType,
    Purpose,
)
from trilogy.core.models.author import SelectLineage, UnionSelectLineage
from trilogy.core.models.build import (
    BuildAggregateWrapper,
    BuildConcept,
    BuildConceptArgs,
    BuildDatasource,
    BuildFilterItem,
    BuildFunction,
    BuildOperandArgs,
    BuildParenthetical,
    BuildRowsetItem,
    BuildRowsetLineage,
    BuildSubselectComparison,
    BuildWhereClause,
    get_concept_arguments,
    is_grouping_identity,
    rollup_reaggregate,
)
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import (
    filter_finer_row_args,
    sourced_arguments,
    sourced_function_arguments,
)
from trilogy.core.processing.condition_utility import (
    decompose_condition,
    padding_disjuncts,
)
from trilogy.core.processing.discovery_utility import get_upstream_concepts
from trilogy.core.processing.node_generators.presence_probe import (
    axis_scalar_reads,
    is_presence_probe,
    member_binding_datasources,
    probe_member_address,
)
from trilogy.core.processing.node_generators.select_node import root_is_unsourced
from trilogy.utility import UniqueList, unique

from .constants import (
    AGGREGATING_DERIVATIONS,
    IN_SET_PLAN,
    REPEAT_BLIND_AGGREGATES,
    ROW_SHAPE_BARRIER_DERIVATIONS,
    DepthLabel,
    EdgeKind,
)
from .edges import (
    EdgeMap,
    add_edge,
    edge_kind,
    lineage_predecessors,
    lineage_subgraph,
)
from .functional_dependency import (
    concept_attr_fd_closure,
    joined_fd_closure,
    minimize_build_grain,
    origin_relation_stored,
    strict_fd_determines,
)
from .models import ConceptAttrs
from .network_build import null_sensitive
from .projection import (
    concept_satisfiable,
    decided_at_output_grain,
    lineage_crosses_row_shape_barrier,
    lineage_existence_only,
    lineage_existence_parts,
    literal_producible,
    origin_inputs_sourceable,
)
from .staged_where import cross_row_stage_args
from .union_arms import (
    arm_scope,
    is_union_concept,
    nest_scope,
    union_args,
    union_arm_identities,
)

UpstreamFetcher = Callable[[BuildConcept, BuildEnvironment], list[BuildConcept]]


# Phase suffix appended to a label when a concept is reached via the WHERE
# recursion. The same concept can appear once in the SELECT (blank) sub-graph
# and once in the WHERE (condition) sub-graph; the suffix is what keeps them
# distinct so we don't try to promote/demote a single shared node.
PHASE_CONDITION_SUFFIX = "@condition"

# A `then where` chain gives each stage's cross-row computations a distinct
# input population (the rows passing the stages before it). Population is
# identity: two gates over different populations must not share a node, a
# bucket, or a feeder scan. Each cross-row-hosting stage after the first
# therefore plans under a stage-qualified condition label, splitting its whole
# lineage subtree (and its root_d1 feeder) from the other stages'.
_STAGE_QUALIFIER_PREFIX = ":s"


def _resolved(concept: BuildConcept, environment: BuildEnvironment) -> BuildConcept:
    """The environment's own build of `concept`, or `concept` when it has none."""
    return environment.concepts.get(concept.address, concept) or concept


def _known_concepts(
    addresses: Iterable[str], environment: BuildEnvironment
) -> list[BuildConcept]:
    return [environment.concepts[a] for a in addresses if a in environment.concepts]


def _own_concept(address: str, environment: BuildEnvironment) -> BuildConcept | None:
    """The concept at `address` when it still answers under that address; a
    collapsed merge member resolves to its canonical instead."""
    concept = environment.concepts.get(address)
    return concept if concept is not None and concept.address == address else None


def _axis_reads(concept: BuildConcept, environment: BuildEnvironment) -> set[str]:
    """The members a scalar reads, a probe standing for its member: a probe is
    padded by the merge, so a scalar over it (`not (r.k is not null)`) reads
    it on the joined rows."""
    out = set()
    for arg in concept.concept_arguments:
        member = (
            probe_member_address(arg.address, environment)
            if is_presence_probe(arg.address)
            else None
        )
        out.add(member or arg.address)
    return out


def _rowset_of(concept: BuildConcept) -> str | None:
    """The rowset `concept` is a handle of."""
    lineage = concept.lineage
    return lineage.rowset.name if isinstance(lineage, BuildRowsetItem) else None


def _union_key_siblings(
    concept: BuildConcept, environment: BuildEnvironment
) -> UniqueList[BuildConcept]:
    """Sibling `union(...)` concepts that stack a key for every arm of this
    union, e.g. `all_k <- union(k1, k2)` beside `all_amt <- union(amt, pad)`.
    Such a sibling is the stacked row identity of this union's output."""
    if not isinstance(concept.lineage, BuildFunction):
        return UniqueList()
    arms = concept.lineage.concept_arguments
    out: list[BuildConcept] = []
    for other in environment.concepts.values():
        if other.address == concept.address or other.derivation != Derivation.UNION:
            continue
        if not isinstance(other.lineage, BuildFunction):
            continue
        other_args = {x.address for x in other.lineage.concept_arguments}
        if all(
            a.address in other_args or (a.keys and set(a.keys) & other_args)
            for a in arms
        ):
            out.append(other)
    return unique(out, "address")


def _walk_aggregate_grain_inputs(
    concept: BuildConcept,
    environment: BuildEnvironment,
    seen: set[str] | None = None,
) -> list[BuildConcept]:
    """Collect row-identity concepts an aggregate needs from its arg's
    upstream, without crossing a row-identity boundary.

    Each concept defines its own row identity if it is:
      - a rowset (row identity = its declared grain)
      - a property with keys (row identity = its keys)

    Walks through grain-preserving wrappers to find the row identity, then
    stops:
      - FilterItem: walk only ``content`` (the value being filtered defines
        row identity; ``where`` predicates do not)
      - Function (BASIC): walk all concept args (a row-level expression
        inherits row identity from its inputs)
      - AGGREGATE / ROWSET: do not descend (the inner aggregate has already
        collapsed its upstream rows to its own ``by`` grain; a rowset
        defines a fresh row identity we've already captured)"""
    seen = seen if seen is not None else set()
    if concept.address in seen:
        return []
    seen.add(concept.address)

    if concept.derivation == Derivation.AGGREGATE:
        return []
    if concept.derivation == Derivation.ROWSET:
        return _known_concepts(concept.grain.components, environment)
    if concept.derivation == Derivation.UNION:
        # A union output's per-arm keys can't be stacked into one column, so
        # its usable row identity is a sibling union over those keys (which a
        # UnionNode CAN output). Without one, fall through to the per-arm key
        # demand: unsatisfiable, but loud, never a silent dedup.
        siblings = _union_key_siblings(concept, environment)
        if siblings:
            return siblings
    if (
        isinstance(concept.lineage, BuildFilterItem)
        and isinstance(concept.lineage.content, BuildConcept)
        and not concept.lineage.content.grain.components
    ):
        # A filter's keys name its KEY content as an entity; a grainless one
        # (a union output) is a row value, so its rows are the identity.
        return _walk_aggregate_grain_inputs(concept.lineage.content, environment, seen)
    if derived_key(concept):
        return [concept]
    if concept.purpose == Purpose.PROPERTY and concept.keys:
        return _known_concepts(concept.keys, environment)
    if concept.lineage is None:
        return []
    if isinstance(concept.lineage, BuildFilterItem):
        # A filter's row identity is its content's; the where clause is a
        # predicate, not part of the result's row identity.
        content = concept.lineage.content
        if isinstance(content, BuildConcept):
            return _walk_aggregate_grain_inputs(content, environment, seen)
        return []
    collected: list[BuildConcept] = []
    # a scalar of an inner aggregate's grain keys is read on its rows
    inner_grain = _inner_aggregate_grain(concept.lineage)
    for arg in concept.lineage.concept_arguments:
        if _function_of(arg, inner_grain):
            collected.extend(_known_concepts(sorted(inner_grain), environment))
        else:
            collected.extend(_walk_aggregate_grain_inputs(arg, environment, seen))
    return collected


def derived_key(concept: BuildConcept) -> bool:
    """A key computed by an expression is its own row identity, not its
    inputs'. A rename of a key is not: it has its source's rows."""
    if concept.purpose != Purpose.KEY or concept.derivation != Derivation.BASIC:
        return False
    lineage = concept.lineage
    return not (
        isinstance(lineage, BuildFunction)
        and lineage.operator == FunctionType.ALIAS
        and all(arg.purpose == Purpose.KEY for arg in lineage.concept_arguments)
    )


def _split_condition_label(label: str) -> tuple[str, int | None] | None:
    """Split a condition-phase label into its (scope, stage index) parts, or
    None if it is not a condition-phase label at all. The stage index is None
    for the plain `@condition` phase and an int for a stage-qualified
    `@condition:s<N>` one. Sole parser of the label format."""
    scope, sep, qualifier = label.partition(PHASE_CONDITION_SUFFIX)
    if not sep:
        return None
    if not qualifier:
        return scope, None
    if qualifier.startswith(_STAGE_QUALIFIER_PREFIX):
        stage = qualifier[len(_STAGE_QUALIFIER_PREFIX) :]
        if stage.isdigit():
            return scope, int(stage)
    return None


def _scope_and_phase(label: str) -> tuple[str, str]:
    """Split a label into its (scope, phase) parts. scope is "" for the outer
    query and the rowset name for rowset internals; phase is "blank" or
    "condition" (including stage-qualified `@condition:s<N>` labels, which are
    one phase here; callers that care about the stage ask for it by name)."""
    parsed = _split_condition_label(label)
    if parsed is None:
        return label, "blank"
    return parsed[0], "condition"


def _condition_label(scope_label: str) -> str:
    """Build the condition-phase label from a blank-phase label."""
    return f"{scope_label}{PHASE_CONDITION_SUFFIX}"


def stage_condition_label(scope_label: str, stage_index: int) -> str:
    """The condition-phase label for a specific `then where` stage's cross-row
    computations."""
    return (
        f"{scope_label}{PHASE_CONDITION_SUFFIX}"
        f"{_STAGE_QUALIFIER_PREFIX}{stage_index}"
    )


def condition_stage_of_label(label: str) -> int | None:
    """The `then where` stage index a condition-phase label is qualified with,
    or None for the plain condition phase (and all non-condition labels)."""
    parsed = _split_condition_label(label)
    return parsed[1] if parsed else None


def _effective_label(
    concept: BuildConcept, label: str, materialized_roots: frozenset[str] = frozenset()
) -> str:
    """ROOT concepts represent input columns; their scan is shared between
    the SELECT and WHERE phases, so they always live in the blank-phase
    (scope-only) label. Everything else uses the recursion's label as-is.

    A concept in `materialized_roots` is sourced directly from a datasource
    that materializes it (a precomputed/summary table), so it behaves as a
    ROOT input here even though its lineage is derived. The set also carries
    pinned presence probes (see `pinned_probe_addresses`), which are computed
    on their member's own scan and share it between phases the same way.

    A UNION is one stacked source read in place by both phases: a WHERE over
    a stacked column is applied inside each arm, never by re-stacking the
    arms as a separate condition-phase twin."""
    if concept.address in materialized_roots or concept.derivation in (
        Derivation.ROOT,
        Derivation.UNION,
    ):
        return _scope_and_phase(label)[0]
    return label


def classify_depth(
    concept: BuildConcept, label: str, materialized_roots: frozenset[str] = frozenset()
) -> DepthLabel:
    """Tag a concept by its placement role.

    `d1` means "this node was reached via the condition-phase recursion". The
    phase is encoded in the label, so the SELECT and WHERE walks build
    disjoint sub-graphs and a concept that participates in both gets two
    distinct nodes.

    A `materialized_roots` concept is a datasource scan, not a row-shape
    barrier, so it never gets the d0 (barrier) tag."""
    _, phase = _scope_and_phase(label)
    if phase == "condition":
        return DepthLabel.D1
    if (
        concept.address not in materialized_roots
        and concept.derivation in ROW_SHAPE_BARRIER_DERIVATIONS
    ):
        return DepthLabel.D0
    return DepthLabel.STAR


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


def _lineage_args(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """The default: concepts the lineage's expression directly consumes. An
    aggregate the statement re-aggregates from a partial consumes that partial
    (`BuildEnvironment.partial_sources`)."""
    return [
        _resolved(p, environment)
        for p in sourced_arguments(concept, environment.partial_sources)
    ]


def _upstream_default(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """Lineage args minus existence-only ones (a semijoin RHS), which get a
    side-channel `existence` edge instead (see `build_concept_graph`)."""
    existence_only = lineage_existence_only(concept)
    return [
        c
        for c in _lineage_args(concept, environment)
        if c.address not in existence_only
    ]


def _upstream_labels(
    concept: BuildConcept,
    upstreams: list[BuildConcept],
    label: str,
    environment: BuildEnvironment,
) -> list[str]:
    """The label each upstream is walked under. A UNION's arguments each open
    their own arm scope (see `union_arms`), nested under the union's scope;
    every other derivation hands its recursion label down unchanged."""
    if not is_union_concept(concept):
        return [label] * len(upstreams)
    scope = _scope_and_phase(label)[0]
    by_address = {
        arg.address: nest_scope(scope, arm_scope(identity))
        for arg, identity in zip(
            union_args(concept), union_arm_identities(concept, environment)
        )
    }
    return [by_address.get(upstream.address, label) for upstream in upstreams]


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
        scopes_of[node_attrs.address].add(_scope_and_phase(node_attrs.label)[0])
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


def _relation_mates(address: str, environment: BuildEnvironment) -> set[str]:
    """The other members of every scoped-join relation `address` belongs to."""
    mates: set[str] = set()
    for canonical, members in environment.scoped_join_key_groups.items():
        if address == canonical:
            mates |= members
        elif address in members:
            mates |= (members | {canonical}) - {address}
    return mates


def _relation_crosses_row_shape_barrier(
    address: str, environment: BuildEnvironment
) -> bool:
    """Whether a scoped-join relation member is paired with a row-shape
    barrier (a ROWSET handle, an aggregate).

    Only then is the coalesced axis exclusively post-merge: the barrier is an
    opaque body whose row identity exists no earlier than its boundary, so an
    aggregate riding the relation must sit above the join. When every member is
    a plain concept the axis is a native column of each side's own fact, and
    each side aggregates at its authored grain BEFORE the merge coalesces;
    widening there would leak the axis into the GROUP BY and split the answer
    per joined row (the multileg `union join sales.ticket = returns.ticket`
    shape).

    The property is the RELATION's, not the member's, so it holds whichever
    side is named: the handle itself answers True as readily as its mate.
    """
    for member in {address, *_relation_mates(address, environment)}:
        member_concept = environment.concepts.get(member)
        if (
            member_concept is not None
            and member_concept.derivation in ROW_SHAPE_BARRIER_DERIVATIONS
        ):
            return True
    return False


def _collapsible_anchor(concept: BuildConcept, environment: BuildEnvironment) -> bool:
    """An anchor member eligible for the grain-identity redirect: a handle of
    a plain reprojection rowset (single SelectLineage body) the statement
    never references outside the join declaration. A union / multiselect
    anchor (`subset join x = all_combos.b`) participates for real at its own
    multi-arm grain: its outputs span arms, so the relation axis carries
    multiplicity a reprojection at key grain cannot. An OUTPUT-authored
    anchor (any of its handles in the select closure; the outputs-only
    closure excludes the join declarations and WHERE) is a first-class row
    contributor whose canonical co-grain siblings must keep sharing, since
    redirecting breaks same-key zip narrowing."""
    lineage = concept.lineage
    if not (
        isinstance(lineage, BuildRowsetItem)
        and isinstance(lineage.rowset.select, SelectLineage)
    ):
        return False
    rowset_name = lineage.rowset.name
    for addr in environment.statement_output_addresses or ():
        authored = environment.concepts.get(addr)
        if authored is not None and _rowset_of(authored) == rowset_name:
            return False
    return True


def _rowset_local_grain_identity(
    grain_concept: BuildConcept,
    rowset_name: str,
    environment: BuildEnvironment,
    keep_rowsets: frozenset[str],
) -> BuildConcept:
    """Map a rowset handle's grain key back to the handle's OWN rowset member
    when the scoped-merge canonicalization re-grained it onto the relation's
    other side (`subset join nov_data.k = qualifying.k` leaves nov_data
    handles at Grain<qualifying.k>). Demanding the canonical would drag the
    anchor rowset in as a real row contributor even when the query never
    references it; the row identity of a rowset handle is its rowset's grain
    expressed in its own handles. Only an identity-path mate redirects: a
    substituted member (address mismatch) is owned by the substitution plan
    and its canonical stays demanded. `keep_rowsets` names anchor rowsets the
    consuming aggregate already groups BY: those are first-class row
    contributors whose canonical the co-grain siblings must keep sharing
    (redirecting breaks the zip's same-key narrowing evidence)."""
    own_rowset = _rowset_of(grain_concept)
    if own_rowset == rowset_name:
        return grain_concept
    if not _collapsible_anchor(grain_concept, environment):
        return grain_concept
    if own_rowset in keep_rowsets:
        return grain_concept
    for mate in sorted(_relation_mates(grain_concept.address, environment)):
        mate_concept = _own_concept(mate, environment)
        if mate_concept is not None and _rowset_of(mate_concept) == rowset_name:
            return mate_concept
    return grain_concept


def _aggregate_by_rowsets(aggregate: BuildConcept) -> frozenset[str]:
    """Rowset names the aggregate's authored `by` keys belong to."""
    lineage = aggregate.lineage
    if not isinstance(lineage, BuildAggregateWrapper):
        return frozenset()
    return frozenset(
        by.lineage.rowset.name
        for by in lineage.by
        if isinstance(by.lineage, BuildRowsetItem)
    )


def _rowset_row_identity(
    rowset: BuildRowsetLineage, environment: BuildEnvironment
) -> list[BuildConcept]:
    """A rowset's row identity expressed in its own members: the authored
    select's grain, prefix-mapped into the rowset namespace.

    Every member of one rowset shares this identity: an aggregate over any
    member consumes the rowset's ROWS, so per-member inherited FD grains must
    not stand in for it (they would split same-output-grain sums into sibling
    aggregate buckets re-joined null-safe on the dim tuple, and dedup a
    deliberately fanned-out member). Empty when the select is grainless or a
    grain key has no member handle; callers fall back to the per-member
    walk. A set op's identity is its key outputs (its arms' grain and a UNION
    ALL's arm key)."""
    if isinstance(rowset.select, UnionSelectLineage):
        return [
            member
            for address in sorted(rowset.derived_concepts)
            if (member := environment.concepts.get(address)) is not None
            and member.purpose == Purpose.KEY
        ]
    # a renamed output (`s_cust as cust`) re-exposes its body column through
    # a select alias; the grain is spelled in body columns
    by_body: dict[str, BuildConcept] = {}
    for address in sorted(rowset.derived_concepts):
        member = environment.concepts.get(address)
        if member is not None and isinstance(member.lineage, BuildRowsetItem):
            content = member.lineage.content
            body = (
                content.lineage.concept_arguments[0].address
                if isinstance(content.lineage, BuildFunction)
                and content.lineage.operator == FunctionType.ALIAS
                else content.address
            )
            by_body.setdefault(body, member)
    out: list[BuildConcept] = []
    for comp in sorted(rowset.select.grain.components):
        member = by_body.get(comp) or environment.concepts.get(f"{rowset.name}.{comp}")
        if member is None:
            return []
        out.append(member)
    return out


def _scoped_canonical(
    concept: BuildConcept, environment: BuildEnvironment
) -> BuildConcept:
    """The canonical a scoped-relation member coalesces to. An inherited member
    grain carries the canonical (the scoped-merge canonicalization re-grains
    handles onto it), so row-identity members must enter the redirect in the
    same space; handing the redirect a side member directly skips the
    `keep_rowsets` guard and breaks the zip's same-key narrowing evidence,
    widening the plan to FULL."""
    for canonical, members in environment.scoped_join_key_groups.items():
        if concept.address in members:
            canon = _own_concept(canonical, environment)
            if canon is not None:
                return canon
    return concept


def _expand_aggregate_row_identities(
    inputs: list[BuildConcept], environment: BuildEnvironment
) -> list[BuildConcept]:
    """A row-identity concept that is itself an aggregate stands in for that
    aggregate's output rows, which are keyed by its grouping grain, so its
    usable row identity is those grain keys (`max(lp_avg ? bucket_id = 1)`
    reads bucket-grain rows, not "one row per lp_avg"). Substituting the grain
    lets same-row-grain aggregates over sibling metrics share one input stream
    (avg/count/count-distinct pivot families all reading bucket-grain rows),
    matching how a DIRECT inner-aggregate arg already contributes its output
    grain in `_upstream_aggregate`. The abstract all-rows marker is never a
    real column; a grainless (global) aggregate is one row and contributes
    nothing."""
    out: list[BuildConcept] = []
    for c in inputs:
        if c.derivation != Derivation.AGGREGATE:
            out.append(c)
            continue
        out.extend(
            environment.concepts[g]
            for g in sorted(c.grain.components)
            if g in environment.concepts and g != ALL_ROWS_ADDRESS
        )
    return out


def _walk_scoped_aggregate_grain_inputs(
    aggregate: BuildConcept, concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """`_walk_aggregate_grain_inputs`, with a rowset member contributing its
    rowset's row identity (not its own inherited FD grain) and a rowset
    handle's grain keys redirected to its own rowset members (see
    `_rowset_local_grain_identity`)."""
    lineage = concept.lineage
    if not isinstance(lineage, BuildRowsetItem):
        inputs = _expand_aggregate_row_identities(
            _walk_aggregate_grain_inputs(concept, environment), environment
        )
        # a member reached through an expression (a presence probe keyed on
        # it) is read at its rowset's identity, as a bare one is
        out: list[BuildConcept] = []
        for c in inputs:
            if isinstance(c.lineage, BuildRowsetItem):
                out.extend(
                    _walk_scoped_aggregate_grain_inputs(aggregate, c, environment)
                )
            else:
                out.append(c)
        if _reads_value_set(aggregate, concept, out, environment):
            return [concept]
        return out
    # Counting a key counts its own values; anything else ranges over the
    # rowset's identity.
    counted = _counted_key(aggregate)
    inputs = (
        []
        if counted is not None and counted.address == concept.address
        else _rowset_row_identity(lineage.rowset, environment)
    )
    if inputs and environment.scoped_join_key_groups:
        inputs = [_scoped_canonical(c, environment) for c in inputs]
    if not inputs:
        inputs = _walk_aggregate_grain_inputs(concept, environment)
    if not inputs or not environment.scoped_join_key_groups:
        return inputs
    keep_rowsets = _aggregate_by_rowsets(aggregate) - {lineage.rowset.name}
    return [
        _rowset_local_grain_identity(c, lineage.rowset.name, environment, keep_rowsets)
        for c in inputs
    ]


def _reads_value_set(
    aggregate: BuildConcept,
    argument: BuildConcept,
    identity: list[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """A repeat-blind aggregate over one column, bare or in a scalar of it
    alone, reads only the column's set of values (`ValueSet.value_set_min_exact`
    and its siblings), which a complete binding holds at whatever grain it is
    stored. The row identity stays the preferred read, since sibling
    aggregates share its stream; where no datasource binds a component of it,
    the column's own values are its identity. A repeat-sensitive aggregate has
    no such reading (`ValueSet.value_set_misses_repeats`)."""
    lineage = aggregate.lineage
    return (
        isinstance(lineage, BuildAggregateWrapper)
        and lineage.function.operator in REPEAT_BLIND_AGGREGATES
        and {c.address for c in lineage.function.concept_arguments}
        == {argument.address}
        and argument.canonical_address
        in environment.non_partial_materialized_canonical_concepts
        and any(root_is_unsourced(c, environment) for c in identity)
    )


def _aggregate_authored_grain(
    concept: BuildConcept, out_grain: frozenset[str], environment: BuildEnvironment
) -> frozenset[str]:
    """Redirect an aggregate's grain component the scoped-merge
    canonicalization moved onto the relation's other side back to the
    aggregate's own authored `by` key. `sum(x) by nov_data.k` under
    `subset join nov_data.k = qualifying.k` builds with
    Grain<qualifying.k> even though its `by` args stay `nov_data.k` (the
    identity path keeps both addresses alive); grouping the bucket on the
    canonical demands the anchor rowset as a real input. A SUBSTITUTED `by`
    arg already reads as the canonical itself, so a participating relation
    (union direct-join) keeps its coalesced-axis grain."""
    lineage = concept.lineage
    if not isinstance(lineage, BuildAggregateWrapper):
        return out_grain
    by_addrs = {c.address for c in lineage.by}
    if not by_addrs:
        return out_grain
    redirected: set[str] = set()
    for g in out_grain:
        if g in by_addrs:
            redirected.add(g)
            continue
        chosen = g
        g_concept = environment.concepts.get(g)
        if g_concept is not None and _collapsible_anchor(g_concept, environment):
            for mate in sorted(_relation_mates(g, environment) & by_addrs):
                if _own_concept(mate, environment) is not None:
                    chosen = mate
                    break
        redirected.add(chosen)
    return frozenset(redirected)


def is_grain_identity(node: object) -> bool:
    """The desugared form of `grain(a, b, ...)`: a hash over the members joined
    by `GRAIN_SEPARATOR` (`grain_hash`). The separator is a control character no
    author can write, so the shape identifies the desugar unambiguously; a
    hand-written `hash(x, md5)` never matches."""
    if not isinstance(node, BuildFunction) or node.operator != FunctionType.HASH:
        return False
    joined = node.arguments[0] if node.arguments else None
    return (
        isinstance(joined, BuildFunction)
        and joined.operator == FunctionType.CONCAT_WS
        and bool(joined.arguments)
        and joined.arguments[0] == GRAIN_SEPARATOR
    )


def _row_identity_components(
    concept: BuildConcept, environment: BuildEnvironment
) -> frozenset[str]:
    """Concepts an aggregate counts a `grain(...)` tuple over.

    `count(grain(a, b))` counts DISTINCT (a, b) combinations: the tuple members
    are the aggregate's own dedup key, consumed by the count, not an axis its
    value varies along. So a relation member reaching the axis widening only
    through one is a false axis: grouping the branch by it slices the count
    per member value, and the outer select can only dedup, never
    re-aggregate."""
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        return frozenset()
    out: set[str] = set()
    stack: list[object] = list(concept.lineage.function.arguments)
    seen: set[int] = set()
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        if is_grain_identity(node):
            assert isinstance(node, BuildFunction)
            out.update(
                arg.address
                for arg in node.concept_arguments
                if isinstance(arg, BuildConcept)
            )
            continue
        if isinstance(node, BuildConcept):
            # `count(grain(...) ? cond)` reaches the tuple through the filter's
            # content, and the desugar itself is hoisted to a virtual concept.
            resolved = _resolved(node, environment)
            stack.append(resolved.lineage)
        elif isinstance(node, BuildFilterItem):
            stack.append(node.content)
        elif isinstance(node, BuildFunction):
            stack.extend(node.arguments)
    return frozenset(out)


def _aggregate_relation_members(
    concept: BuildConcept,
    environment: BuildEnvironment,
    aggregate_input_grain: frozenset[str],
) -> frozenset[str]:
    """Statement-scoped relation members an aggregate's inputs ride: the axis
    columns its input stream pairs on (see the caller in `_add_concept`).

    The MEASURE the aggregate reads can itself be a relation member
    (`count(r_filtered.return_quantity)` under `union join quantity =
    r_filtered.return_quantity`). It never enters `aggregate_input_grain`
    (an argument contributes its own grain, not itself), but a measure the
    relation pairs on is an axis column like any other: the aggregate reads
    it per coalesced axis row, so the input stream has to pair on it or
    loses that leg of the pairing. Only the FUNCTION's arguments
    count: the wrapper's `by` grain is already the output grain, and feeding
    those back through here re-adds them as axis members and splits the
    answer per joined row.

    ...but never the ANCHOR-side member the aggregate itself reads. A rowset
    handle read per axis row is a presence measure (NULL on axis rows the
    boundary never matched, so `count(handle)` per axis is a meaningful 0/1).
    The anchor-side key is the axis, so grouping by the very key being
    counted is degenerate: `count(cust_id)` beside `region` becomes 1 per
    customer instead of the customers per region.

    Nor a member the aggregate names inside a counted `grain(...)` tuple:
    that is row identity, not an axis (`_row_identity_components`)."""
    candidates = set(aggregate_input_grain)
    read = (
        [
            c
            for arg in sourced_function_arguments(concept, environment.partial_sources)
            for c in get_concept_arguments(arg)
        ]
        if isinstance(concept.lineage, BuildAggregateWrapper)
        else []
    )
    candidates |= {arg.address for arg in read}
    own_anchor_args = {
        arg.address for arg in read if not isinstance(arg.lineage, BuildRowsetItem)
    }
    row_identity = _row_identity_components(concept, environment)
    return frozenset(
        addr
        for addr in candidates & _statement_scoped_relation_members(environment)
        if _relation_crosses_row_shape_barrier(addr, environment)
        and addr not in own_anchor_args
        and addr not in row_identity
    )


def _aggregates_a_coalescing_member(
    concept: BuildConcept, environment: BuildEnvironment
) -> bool:
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        return False
    coalescing = environment.domain_graph.coalescing_relation_members()
    return any(
        isinstance(arg, BuildConcept) and arg.address in coalescing
        for arg in sourced_function_arguments(concept, environment.partial_sources)
    )


def _where_keeps_padded_rows(
    concept: BuildConcept, input_grain: frozenset[str], walk: "_Walk"
) -> bool:
    """A WHERE keeps a `union join` row its rowset pads where it tests the
    joined key, or holds on NULL over a column of that rowset: an aggregate
    of the rowset under it reads the joined rows
    (`Rowsets.total_reads_joined_rows`). One the WHERE reads sees every row,
    where the padded ones add nothing to it. Only a count: 0 over no rows,
    where any other is NULL, as the side's own total LEFT-joined on nothing
    reads on a row it never held (`_keyless_type`)."""
    return concept.zero_on_empty and _where_reads_padding(concept, input_grain, walk)


def _where_reads_padding(
    concept: BuildConcept,
    input_grain: frozenset[str],
    walk: "_Walk",
    by_key: bool = True,
    grouped: frozenset[str] = frozenset(),
) -> bool:
    """The WHERE tests the joined key of an axis `input_grain` rides
    (`by_key`), or holds on NULL over a column of a rowset the axis pads that
    is not one of the `grouped` columns, whose test keeps or drops whole
    groups, where a group holds more than one input row."""
    environment = walk.environment
    axis = input_grain & environment.domain_graph.coalescing_relation_members()
    if not axis or concept.address in walk.where_reads:
        return False
    reads = {
        (probe_member_address(a, environment) if is_presence_probe(a) else a)
        for a in walk.where_reads
    }
    if by_key and axis & reads:
        return True
    names = {n for a in axis if (n := _rowset_name_of(a, environment))}
    # a WHERE aggregate keyed by a padded rowset's column has a group of the
    # padded rows (135371: `sum(r.v0) by t.tag`, NULL on `r`'s alone)
    keyed = [
        c
        for a in walk.where_reads
        if (c := environment.concepts.get(a)) is not None
        and c.derivation == Derivation.AGGREGATE
        and c.grain
        and any(_rowset_name_of(k, environment) in names for k in c.grain.components)
    ]
    # unless all of it is one rowset's own, tested per group of the joined
    # key: its padded rows only add NULLs a NULL-skipping aggregate ignores
    # (63651; 150849 keys the test off the joined key)
    if keyed and (
        concept.zero_on_empty
        or len(_side_rowsets([concept, *keyed], environment)) != 1
        or not all(c.grain.components <= grouped & axis for c in keyed if c.grain)
    ):
        return True
    # a group of one input row passes the WHERE as that row does; a group
    # coarser than the rows shown is read up, the rows kept decided elsewhere
    if grouped and (input_grain <= grouped or not walk.row_dimensions <= grouped):
        return False
    return any(
        _rowset_name_of(a, environment) in names
        for a in walk.null_holding_reads - grouped
    )


def _window_reads(
    concepts: Sequence[BuildConcept], environment: BuildEnvironment
) -> frozenset[str]:
    lineages = {c.address for c in concepts}
    for c in concepts:
        lineages |= get_upstream_concepts(c)
    return frozenset(
        a.address
        for addr in lineages
        if (w := environment.concepts.get(addr)) is not None
        and w.derivation == Derivation.WINDOW
        and w.lineage
        for a in w.lineage.concept_arguments
    )


def _side_rowsets(
    concepts: Iterable[BuildConcept], environment: BuildEnvironment
) -> set[str | None]:
    """The rowsets the aggregates' arguments and grains read."""
    return {
        _rowset_name_of(a, environment)
        for c in concepts
        for a in [
            *(c.grain.components if c.grain else []),
            *(
                arg.address
                for arg in sourced_function_arguments(c, environment.partial_sources)
                if isinstance(arg, BuildConcept)
            ),
        ]
    }


def _rowset_name_of(address: str, environment: BuildEnvironment) -> str | None:
    concept = environment.concepts.get(address)
    return _rowset_of(concept) if concept is not None else None


def _aggregate_axis_members(
    concept: BuildConcept,
    environment: BuildEnvironment,
    aggregate_input_grain: frozenset[str],
    out_grain: frozenset[str],
    padded: bool = False,
) -> tuple[frozenset[str], frozenset[str]]:
    """The relation members an aggregate's inputs ride, split by how they
    apply: (members to widen its grouping grain by, `union join` axis its input
    stream pairs on).

    Widen by a member whose relation the `by` already names, so widening keeps
    its grain. Not a SUBSET axis the `by` names under no spelling: `sum(rs.amt)`
    by `customer_id` under `subset join rs.oid = order_id` sums per customer,
    not per order.

    A `union join` axis the `by` does not name pairs the input stream with
    every side's member, but the answer stays at the authored grain. Widening
    the grouping grain instead splits `stddev(quantity)` by `state` into one
    row per axis row, which no merge above can recombine."""
    widen: set[str] = set()
    coalesced: set[str] = set()
    coalescing = environment.domain_graph.coalescing_relation_members()
    # a NULL-absorbing argument is evaluated on every axis row, padded ones too
    # and so is any argument where the WHERE keeps a padded row
    absorbing = null_sensitive(concept) or padded
    # a `by` rename of a member (`a.k as k`) names the member's relation
    named = {
        c.address
        for address in out_grain
        if (grain_concept := environment.concepts.get(address)) is not None
        for c in through_renames([grain_concept])
    } | set(out_grain)
    for addr in _aggregate_relation_members(
        concept, environment, aggregate_input_grain
    ):
        relation = {addr} | _relation_mates(addr, environment)
        if relation & named:
            widen.add(addr)
        if relation & coalescing and (absorbing or not relation & named):
            coalesced |= relation
    return frozenset(widen), frozenset(coalesced)


def _upstream_aggregate(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """AGGREGATE: lineage args plus row-identity concepts of each function
    arg (property keys, rowset grain). Stops at inner aggregate boundaries
    via `_walk_aggregate_grain_inputs`.

    An arg that is itself an inner aggregate (`avg(daily_rides) by
    start_station.id`, daily_rides = `count(...) by ride_date`) contributes its
    OUTPUT grain (ride_date) as a row-level input: that grain key is the join
    bridge between the outer aggregate's grouping dimension (start_station.id)
    and the inner aggregate's value. Without it the dimension is row-sourced
    alone and the input merge cross-joins ON 1=1. Mirrors `_aggregate_input_grain`
    (which already includes it) so the graph edges and the computed input grain
    agree."""
    # A grand-total (`by *`) aggregate's grouping key is the abstract
    # `__preql_internal.all_rows` marker. It is a single-row cross-join marker,
    # never a real sourced column; demanding it forces the input scan to
    # project `1 as __preql_internal.all_rows` and the consumer to INNER JOIN on
    # it instead of cross-joining ON 1=1.
    base = [
        c for c in _lineage_args(concept, environment) if c.address != ALL_ROWS_ADDRESS
    ]
    if isinstance(concept.lineage, BuildAggregateWrapper):
        for arg in sourced_function_arguments(concept, environment.partial_sources):
            # a rowset member inside an inline expression (`sum(rs.a * rs.b)`)
            # is read at its rowset's identity, as a bare one is
            if isinstance(arg, BuildConceptArgs) and not isinstance(arg, BuildConcept):
                for sub in arg.concept_arguments:
                    if sub.derivation == Derivation.ROWSET:
                        base.extend(
                            _walk_scoped_aggregate_grain_inputs(
                                concept, sub, environment
                            )
                        )
            if isinstance(arg, BuildConcept):
                grain_inputs = _walk_scoped_aggregate_grain_inputs(
                    concept, arg, environment
                )
                if grain_inputs:
                    base.extend(grain_inputs)
                elif arg.derivation == Derivation.AGGREGATE and arg.grain:
                    # The arg is itself an inner aggregate; its output grain is the
                    # join bridge (see docstring). A non-aggregate arg's grain is
                    # NOT added; its own row identity already flows via the walk.
                    base.extend(_known_concepts(arg.grain.components, environment))
    return base


def _upstream_filter(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """FILTER: lineage args plus property keys of the filtered concept
    (matches `resolve_filter_parent_concepts`). A filter over a property
    needs the property's keys to keep the row stream identifiable."""
    base = _upstream_default(concept, environment)
    if isinstance(concept.lineage, BuildFilterItem):
        direct_parent = concept.lineage.content
        if (
            isinstance(direct_parent, BuildConcept)
            and direct_parent.purpose in (Purpose.PROPERTY, Purpose.METRIC)
            and direct_parent.keys
        ):
            base += _known_concepts(direct_parent.keys, environment)
    return base


def _grain_concepts(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    if not concept.grain:
        return []
    return _known_concepts(concept.grain.components, environment)


def _window_aggregate_grain_keys(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """Grain keys of every aggregate in the window's argument closure.

    A window preserves its argument's grain row-for-row. When an argument is
    (or rides, through BASIC expressions, on top of) an aggregate at its own
    group grain, every grain key of that aggregate must be a window parent;
    otherwise a dropped key forces a join-back on (kept_key, aggregate_value),
    which is non-unique and NULL-bearing for ROLLUP subtotal/total rows. Walks
    transitively through BASIC args and stops at each aggregate boundary (a
    nested aggregate already collapsed its own upstream)."""
    extras: list[BuildConcept] = []
    seen: set[str] = set()
    stack = list(_lineage_args(concept, environment))
    while stack:
        arg = stack.pop()
        if arg.address in seen:
            continue
        seen.add(arg.address)
        if arg.derivation == Derivation.AGGREGATE:
            extras.extend(_known_concepts(arg.grain.components, environment))
            continue  # stop at the aggregate boundary
        if arg.derivation == Derivation.BASIC and arg.lineage is not None:
            stack.extend(
                _resolved(p, environment) for p in arg.lineage.concept_arguments
            )
    return extras


def _upstream_window(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """WINDOW: lineage args, the grain keys of any aggregate in the argument
    closure, plus the window's own grain components and keys (matches
    `resolve_window_parent_concepts`)."""
    return (
        _lineage_args(concept, environment)
        + _window_aggregate_grain_keys(concept, environment)
        + _grain_concepts(concept, environment)
        + _known_concepts(concept.keys or (), environment)
    )


def _children(expr: BuildConceptArgs) -> Iterable[object]:
    if isinstance(expr, BuildOperandArgs):
        return expr.operands
    return (expr.content,) if isinstance(expr, BuildParenthetical) else ()


def _memberships(expr: object) -> Iterable[BuildSubselectComparison]:
    if isinstance(expr, BuildSubselectComparison):
        yield expr
    elif isinstance(expr, BuildConceptArgs):
        for child in _children(expr):
            yield from _memberships(child)


def _existence_row_pairs(
    atom: object, atom_row_addrs: list[str]
) -> list[tuple[str, str]]:
    """Each set paired with the row arguments its own membership tests. A set
    in an OR is not read by the atom's other row arguments: pairing it with a
    WHERE aggregate a sibling set is computed from orders that aggregate after
    this set, and two such pairings over one aggregate group are a cycle."""
    pairs: list[tuple[str, str]] = []
    paired: set[str] = set()
    for membership in _memberships(atom):
        own = [c.address for c in membership.row_arguments]
        for group in membership.existence_arguments:
            for ec in group:
                if own:
                    paired.add(ec.address)
                pairs += [(ec.address, row) for row in own]
    groups = atom.existence_arguments if isinstance(atom, BuildConceptArgs) else ()
    for group in groups:
        for ec in group:
            if ec.address not in paired:
                pairs += [(ec.address, row) for row in atom_row_addrs]
    return pairs


def _upstream_subselect(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """SUBSELECT: lineage args plus grain components (matches
    `resolve_subselect_parent_concepts`)."""
    return _lineage_args(concept, environment) + _grain_concepts(concept, environment)


_UPSTREAM: dict[Derivation, UpstreamFetcher] = {
    Derivation.AGGREGATE: _upstream_aggregate,
    Derivation.FILTER: _upstream_filter,
    Derivation.WINDOW: _upstream_window,
    Derivation.SUBSELECT: _upstream_subselect,
}


def upstream_concepts(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """Every concept the graph walks from `concept`: its lineage arguments and
    the row identities, grain keys and partition keys its derivation reads."""
    return list(
        _UPSTREAM.get(concept.derivation, _upstream_default)(concept, environment)
    )


def node_id(label: str, address: str) -> str:
    """Compose a concept-graph node key from (label, address).

    For the default outer-query label (``""``), the key is just the bare
    address. For a labeled sub-graph the key is prefixed:
    ``"[my_rowset]local.channel_label"``. The bracketed prefix is what keeps
    the inner and outer copies of the same concept distinct when both appear
    in the graph."""
    return f"[{label}]{address}" if label else address


def _relation_members_declared_by(
    environment: BuildEnvironment, declares: Callable[[DomainEdge], bool]
) -> frozenset[str]:
    """All members of the scoped-join relations with a declared edge
    satisfying `declares`."""
    if not environment.scoped_join_key_groups:
        return frozenset()
    declared = {
        addr
        for e in environment.domain_graph.edges
        if declares(e)
        for addr in (e.source, e.target)
    }
    out: set[str] = set()
    for relation in environment.scoped_join_relations():
        if relation & declared:
            out |= relation
    return frozenset(out)


def _statement_scoped_relation_members(environment: BuildEnvironment) -> frozenset[str]:
    """All addresses of scoped-join relations that can null-extend a side:
    query-level `union/subset join a = b` and global `merge union`. Global
    identity merges are excluded; they pair INNER and never redefine row
    identity."""
    return _relation_members_declared_by(environment, lambda e: e.null_extends)


def renamed_coalescing_relation(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """The `union join` relation a pure rename (through any chain of renames)
    projects, every member of it; empty for anything else."""
    if not (
        isinstance(concept.lineage, BuildFunction)
        and concept.lineage.operator == FunctionType.ALIAS
    ):
        return []
    coalescing = environment.domain_graph.coalescing_relation_members()
    sources = {c.address for c in through_renames([concept])} & coalescing
    relation = set().union(
        *({s} | (_relation_mates(s, environment) & coalescing) for s in sources)
    )
    return [
        c
        for address in sorted(relation)
        if (c := _own_concept(address, environment)) is not None
    ]


def _scalar_of_materialized(
    concept: BuildConcept,
    materialized_roots: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    """A scalar over stored columns only (`plant_year::int` beside a summary
    storing `plant_year`): evaluated on the rows those columns arrive on, it
    adds no row identity of its own."""
    if concept.derivation != Derivation.BASIC or concept.lineage is None:
        return False
    arguments = concept.lineage.concept_arguments
    return bool(arguments) and all(
        argument.address in materialized_roots
        or _scalar_of_materialized(
            _resolved(argument, environment), materialized_roots, environment
        )
        for argument in arguments
    )


def through_renames(concepts: list[BuildConcept]) -> list[BuildConcept]:
    """`concepts` plus the sources their pure renames project."""
    out: list[BuildConcept] = []
    stack = list(concepts)
    while stack:
        concept = stack.pop()
        out.append(concept)
        lineage = concept.lineage
        if (
            isinstance(lineage, BuildFunction)
            and lineage.operator == FunctionType.ALIAS
            and isinstance(lineage.arguments[0], BuildConcept)
        ):
            stack.append(lineage.arguments[0])
    return out


def _unsourced_relation_mates(
    mandatory_list: list[BuildConcept],
    conditions: list[BuildWhereClause],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """Rowset-handle key-group mates the statement never references, requested
    so their scope enters the plan. Without this the mate's rowset is
    absent entirely: a coalescing axis silently collapses to the demanded
    side's own domain, and a subset-declared RAW member stays partial and trips
    the final no-complete-source guard.

    - COALESCING (`union`/`full`) member demanded: projecting one member of
      the group yields the unified axis, so its unauthored rowset mates are
      requested.
    - SUBSET side demanded as a RAW (datasource-bound) member: its only
      binding is partial under the declaration and only the anchor rowset
      carries the axis domain (`subset join cust = members.mid`). A demanded
      ROWSET member never requests its anchor: complete at its own opaque
      boundary, the declaration is pure domain metadata and the plan
      collapses to that side alone. A COMPOSITE relation onto one anchor
      rowset is withheld too; the composite raw-LHS shape is a clean error.

    AUTHORED mates are never requested here: a member the author references
    (projects, null-tests) sources per-side values and presence from its own
    scope via the probe machinery, and the walk already carries it.
    """
    if not environment.scoped_join_key_groups:
        return []
    # a rename projects its source: `a.k as k` demands the member `a.k`
    demanded = {c.address for c in through_renames(mandatory_list)} | {
        c.address for clause in conditions for c in clause.concept_arguments
    }
    authored = environment.statement_authored_addresses
    coalescing = environment.domain_graph.coalescing_relation_members()
    subset_map = environment.domain_graph.subset_join_map()

    def _rowset_mate(address: str) -> BuildConcept | None:
        mate = _own_concept(address, environment)
        if (
            mate is None
            or not isinstance(mate.lineage, BuildRowsetItem)
            or address in demanded
            or (authored is not None and address in authored)
        ):
            return None
        return mate

    def _anchor_rowset_name(address: str) -> str | None:
        concept = environment.concepts.get(address)
        return _rowset_of(concept) if concept is not None else None

    out: dict[str, BuildConcept] = {}
    anchor_rowset_counts: dict[str, int] = {}
    for anchor in set(subset_map.values()):
        name = _anchor_rowset_name(anchor)
        if name is not None:
            anchor_rowset_counts[name] = anchor_rowset_counts.get(name, 0) + 1
    for canonical, members in environment.scoped_join_key_groups.items():
        for member in sorted({canonical, *members} & demanded):
            member_concept = _own_concept(member, environment)
            if member_concept is None:
                continue
            if member in coalescing:
                for other in sorted({canonical, *members} - {member}):
                    mate = _rowset_mate(other)
                    if mate is not None:
                        out[mate.address] = mate
            member_anchor = subset_map.get(member)
            if (
                member_anchor is not None
                and not isinstance(member_concept.lineage, BuildRowsetItem)
                and anchor_rowset_counts.get(
                    _anchor_rowset_name(member_anchor) or "", 0
                )
                == 1
            ):
                mate = _rowset_mate(member_anchor)
                if mate is not None:
                    out[mate.address] = mate
    return [out[addr] for addr in sorted(out)]


def computed_origin_relation_members(environment: BuildEnvironment) -> frozenset[str]:
    """Members of relations (ANY scope) whose collapse left a ROW-SHAPE
    computed origin in `alias_origin_lookup` (`merge recursive_parent into
    root_parent.id`, the origin a RECURSIVE).

    Such a relation is an equality between two DIFFERENT lineages, exactly like
    a statement-scoped computed join key: the collapsed side's computation IS
    the join, the completion merge null-extends, and the axis must surface as
    graph structure. Spelling-identity merges (both sides bare keys) stay
    excluded; they pair INNER and never redefine row identity. So does a
    scalar-derived origin (`merge ka into kb` with `ka <- a.l_key + 1`): each
    side renders its own variant inline on its scan through the derived
    merge-key rail (`_datasource_renders_derived`), and routing it through the
    relation axis instead loses the preserving FULL's null-extended rows. So
    does an origin whose relation a datasource already stores (see
    `origin_relation_stored`): the computation is then a redundant second
    lineage for a column a scan reads, not the join."""
    if not environment.scoped_join_key_groups:
        return frozenset()
    bound = {
        c.address for ds in environment.datasources.values() for c in ds.output_concepts
    }
    out: set[str] = set()
    for relation in environment.scoped_join_relations():
        for member in relation:
            resolved = environment.concepts.get(member)
            origin = environment.alias_origin_lookup.get(member)
            if (
                resolved is not None
                and resolved.address != member
                and origin is not None
                and origin.lineage is not None
                and lineage_crosses_row_shape_barrier(origin)
                and not origin_relation_stored(origin, resolved, environment)
                and origin_inputs_sourceable(origin, bound)
            ):
                out |= relation
                break
    return frozenset(out)


def _composite_relation_sibling_axes(
    addresses: frozenset[str], environment: BuildEnvironment
) -> frozenset[str]:
    """Members of sibling key groups completing a composite scoped relation.

    A FULL/union join on a composite key pairs rows on ALL its legs at once,
    so the joined row identity is every leg's axis. An aggregate whose inputs
    ride one leg (a presence probe over `customer_id`) still consumes rows at
    the FULL composite grain; deduping its input to just the touched leg
    collapses distinct `(customer, item)` pairs into one row per customer and
    undercounts.

    Only authored joins have legs: a global identity `merge` makes its two
    concepts one, so two unrelated merges sharing a namespace are not one
    composite relation."""
    groups = environment.scoped_join_key_groups
    if not groups:
        return frozenset()
    authored = environment.domain_graph.authored_join_members()
    group_sets = {
        canonical: {canonical, *members}
        for canonical, members in groups.items()
        if authored & {canonical, *members}
    }
    # A group's sides are its members' namespaces (a rowset handle's is its
    # rowset); two groups with the same sides are legs of ONE composite
    # relation (`union join a.x = b.x and a.y = b.y`), one FULL JOIN on all legs.
    sides_of = {
        canonical: frozenset(addr.rsplit(".", 1)[0] for addr in g)
        for canonical, g in group_sets.items()
    }
    out: set[str] = set()
    for canonical, group in group_sets.items():
        if not group & addresses:
            continue
        for other, other_group in group_sets.items():
            if other == canonical or sides_of[other] != sides_of[canonical]:
                continue
            out |= other_group
    return frozenset(out - addresses)


def _aggregate_input_grain(
    concept: BuildConcept, environment: BuildEnvironment, out_grain: frozenset[str]
) -> frozenset[str]:
    """The row grain an aggregate's inputs must have before aggregation.

    Every aggregate has one: the aggregate's output grouping grain plus the
    natural grain of each aggregate argument. Aggregates sharing this grain can
    share one input stream; aggregates with different input grains need
    separate streams.
    """
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        return frozenset()
    input_grain: set[str] = set(out_grain)
    for arg in sourced_function_arguments(concept, environment.partial_sources):
        # Descend into inline expressions: `sum(case when ... then
        # web_sales.price else 0)` arrives as a Function, not a BuildConcept, so
        # walking only top-level concept args would miss its fact inputs. Two
        # aggregates over different facts at the same output grain would then
        # look identical and co-source into one raw fact-to-fact join before
        # aggregating (fan-out). A referenced inner aggregate or window has
        # already collapsed to its own grain and is consumed opaquely; a
        # rowset member is read at its rowset's identity, as a bare one is.
        if isinstance(arg, BuildConcept):
            sub_args = [arg]
        elif isinstance(arg, BuildConceptArgs):
            sub_args = [
                c
                for c in arg.concept_arguments
                if isinstance(c, BuildConcept)
                and (
                    c.derivation == Derivation.ROWSET
                    or c.derivation not in ROW_SHAPE_BARRIER_DERIVATIONS
                )
            ]
            # An inner aggregate is read at its own grain, as a bare one is
            # (`sum(s + 0)` is `sum(s)`), and a scalar of those keys on its
            # rows; that scalar's own (finer) grain would fan them out.
            inner_grain = _inner_aggregate_grain(arg)
            if inner_grain:
                input_grain.update(inner_grain)
                sub_args = [c for c in sub_args if not _function_of(c, inner_grain)]
        else:
            continue
        for sub in sub_args:
            grain_inputs = _walk_scoped_aggregate_grain_inputs(
                concept, sub, environment
            )
            if grain_inputs:
                input_grain.update(c.address for c in grain_inputs)
            elif (
                sub.purpose == Purpose.KEY
                and sub.derivation != Derivation.ROOT
                and sub.keys
            ):
                # Aggregating a DERIVED key ranges over the key's distinct
                # domain, not its host scan's rows: its authored grain is the
                # row grain of the scan that computes it, but its identity is
                # its defining keys (`array_agg(derived_key)`: one entry per
                # distinct defining key).
                input_grain.update(sub.keys)
            elif sub.grain:
                input_grain.update(sub.grain.components)
    # GLOBAL aggregates only: their whole population IS the joined axis, so a
    # composite relation's row identity must include every leg (the presence
    # sums over `union join a.k = b.k and a.e = b.e` dedup per (k, e) pair).
    # A dimension-grained aggregate reading one side's member keeps its own
    # input stream; widening it would re-shape isolated two-pass aggregate
    # CTEs.
    if input_grain and not out_grain and environment.scoped_join_key_groups:
        input_grain |= _composite_relation_sibling_axes(
            frozenset(input_grain), environment
        )
    return minimize_build_grain(environment, input_grain)


def _inner_aggregate_grain(arg: BuildConceptArgs) -> set[str]:
    return {
        key
        for c in arg.concept_arguments
        if c.derivation == Derivation.AGGREGATE
        for key in c.grain.components
    }


def _function_of(concept: BuildConcept, keys: set[str]) -> bool:
    """`concept` is fixed once `keys` are: a key, an aggregate `by` some of
    them (`SelectGrain.fixed_on_keys`), or a scalar of those."""
    if concept.address in keys or concept.canonical_address in keys:
        return True
    if not keys:
        return False
    if concept.derivation == Derivation.AGGREGATE:
        return set(concept.grain.components) <= keys
    if concept.derivation != Derivation.BASIC:
        return False
    return all(_function_of(c, keys) for c in concept.concept_arguments)


def _counted_key(concept: BuildConcept) -> BuildConcept | None:
    """The key a COUNT counts: `count(order_id)`, or the content of
    `count(order_id ? cond)`. Counting a key is counting at the key's grain."""
    if not isinstance(concept.lineage, BuildAggregateWrapper):
        return None
    function = concept.lineage.function
    if function.operator != FunctionType.COUNT or len(function.arguments) != 1:
        return None
    content = function.arguments[0]
    if not isinstance(content, BuildConcept):
        return None
    if content.derivation == Derivation.FILTER and isinstance(
        content.lineage, BuildFilterItem
    ):
        inner = content.lineage.content
        if not isinstance(inner, BuildConcept):
            return None
        content = inner
    return content if content.purpose == Purpose.KEY else None


def _aggregate_distinct_rewritable(
    concept: BuildConcept,
    datasources: Sequence[BuildDatasource],
    input_grain: frozenset[str],
    out_grain: frozenset[str],
) -> bool:
    """True for a COUNT whose argument's VALUE is the key that carries the
    aggregate's residual input grain: `count(order_id) by item` or
    `count(order_id ? cond) by item`. Counting a key means counting at the
    key's grain, so the dedup its coarser input stream would perform is
    exactly DISTINCT on the counted value, so the bucket may instead share a
    finer-grain sibling stream and render COUNT(DISTINCT ...).

    A key with a HOME datasource (a table whose grain is exactly that key) is
    never rewritable: its count population is that table's full key set, while
    a sibling fact stream only carries the key values present in the fact
    (`count(user_id)` beside post-fact sums must still count post-less
    users). A sibling whose stream binds the key partially is refused at the
    fold (`ConceptAttrs.aggregate_partial_keys`)."""
    content = _counted_key(concept)
    if content is None:
        return False
    if input_grain - out_grain != frozenset({content.address}):
        return False
    content_identities = {content.address, *content.pseudonyms}
    return not any(
        set(datasource.grain.components) <= content_identities
        and datasource.grain.components
        for datasource in datasources
    )


def _aggregate_partial_keys(
    concept: BuildConcept, datasources: Sequence[BuildDatasource]
) -> frozenset[str]:
    """Keys a datasource binding one of `concept`'s inputs marks `~`: a row
    stream read for it may carry only a subset of their values. A partition's
    `complete where` partiality is not one; the covering union heals it."""
    upstream = get_upstream_concepts(concept)
    return frozenset(
        address
        for datasource in datasources
        if upstream & {c.address for c in datasource.output_concepts}
        for partial in datasource.column_level_partial_concepts
        for address in (partial.address, *partial.pseudonyms)
    )


def _derivable_pseudonym_origins(
    concept: BuildConcept,
    environment: BuildEnvironment,
    datasource_addresses: frozenset[str],
) -> list[BuildConcept]:
    """All derivable pseudonym origins of an unsourceable bare key (ROOT, no
    lineage, bound by no datasource), deterministically ordered by address.

    The typical case is a struct field reached through an unnest:
    `unnest_array.a` parses to the bare key `local.a`, which no datasource binds
    directly; it is only reachable as `attr_access(unnest(array_struct), a)`.
    Swap the bare key for that attr-access origin so the graph walks
    attr_access -> unnest -> datasource instead of dead-ending on a ROOT leaf
    with no source.

    A field name can resolve to MORE THAN ONE origin: two struct arrays both
    exposing `a` leave `local.a` with pseudonyms `{x.a, y.a}`, each its own
    attr-access origin. They are equivalent columns but live over different
    sources, so the caller must pick a *satisfiable* one rather than commit to
    an arbitrary (hash-ordered) pseudonym."""
    if concept.derivation != Derivation.ROOT or concept.lineage is not None:
        return []
    if concept.address in datasource_addresses:
        return []
    # Recursion is bounded: each origin has a lineage, so re-entry on it
    # returns [].
    return environment.merge_origins(concept)


def _resolve_pseudonym_origin(
    concept: BuildConcept,
    environment: BuildEnvironment,
    datasource_addresses: frozenset[str],
) -> BuildConcept | None:
    """Pick the origin the graph should substitute for an unsourceable bare key.

    Among the candidate origins, prefer one whose lineage actually bottoms out
    at a datasource (`concept_satisfiable` against the bound addresses); the
    alternatives are equivalent columns over sources that may not exist in this
    environment. Falling back to the first candidate when none is satisfiable
    keeps the failure loud (a downstream `NoDatasourceException` rather than a
    silent drop). Selection is deterministic (origins are address-sorted), so
    a multi-origin key plans the same way regardless of set iteration
    order."""
    candidates = _derivable_pseudonym_origins(
        concept, environment, datasource_addresses
    )
    if not candidates:
        return None
    for origin in candidates:
        if concept_satisfiable(origin, set(datasource_addresses)):
            return origin
    return candidates[0]


def _alternative_origins(
    concept: BuildConcept,
    environment: BuildEnvironment,
    datasource_addresses: frozenset[str],
) -> list[BuildConcept]:
    """Derivable origins at a DIFFERENT address than the bare key: the genuine
    alternatives that warrant a hub (`local.a` via `uA.a` OR `uB.a`).

    A same-address origin (a merge leaves `local.first_parent` a bare ROOT key
    whose origin is the RECURSIVE concept at the same address) is a
    *promotion*, not an alternative: it is handled by in-place substitution,
    never a hub, so it is excluded here."""
    return [
        o
        for o in _derivable_pseudonym_origins(
            concept, environment, datasource_addresses
        )
        if o.address != concept.address
    ]


def _rowset_key_handles(
    concept: BuildConcept,
    upstreams: list[BuildConcept],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """The handles a BASIC over a rowset's handles is keyed on and does not
    already read: a row derivation of the rowset reads them, so the boundary
    exposes the grain the value is computed at."""
    if concept.derivation != Derivation.BASIC or not concept.keys:
        return []
    read_rowsets = {_rowset_of(u) for u in upstreams} - {None}
    upstream_addrs = {u.address for u in upstreams}
    out: list[BuildConcept] = []
    for key in sorted(concept.keys - upstream_addrs):
        handle = environment.concepts.get(key)
        if handle is not None and _rowset_of(handle) in read_rowsets:
            out.append(handle)
    return out


def _binding_determinants(
    address: str, datasources: Sequence[BuildDatasource]
) -> tuple[frozenset[str], ...]:
    return tuple(
        sorted(
            {
                ds.row_determinants
                for ds in datasources
                if ds.row_determinants
                and address not in ds.row_determinants
                and any(c.concept.address == address for c in ds.columns)
            },
            key=sorted,
        )
    )


def _grain_pin_anchors(concept: BuildConcept) -> frozenset[str]:
    lineage = concept.lineage
    if not (
        isinstance(lineage, BuildFunction)
        and lineage.operator == FunctionType.GRAIN_PIN
    ):
        return frozenset()
    return frozenset(
        arg.address for arg in lineage.arguments[1:] if isinstance(arg, BuildConcept)
    )


@dataclass(frozen=True)
class _Walk:
    """What every `_add_concept` call of one graph build shares."""

    environment: BuildEnvironment
    graph: nx.DiGraph
    edges: EdgeMap
    attrs: dict[str, ConceptAttrs]
    datasources: Sequence[BuildDatasource]
    materialized_roots: frozenset[str] = frozenset()
    datasource_addresses: frozenset[str] = frozenset()
    pinned_probes: frozenset[str] = frozenset()
    # derived WHERE args a scan-filtered root's scan computes
    # (`scan_filter_derivations`)
    scan_computed: frozenset[str] = frozenset()
    # the outputs this plan was asked for
    demanded: frozenset[str] = frozenset()
    # the row arguments of its WHERE, and of its atoms that hold on NULL
    where_reads: frozenset[str] = frozenset()
    null_holding_reads: frozenset[str] = frozenset()
    # the arguments of the SELECT's windows
    window_reads: frozenset[str] = frozenset()

    @cached_property
    def row_dimensions(self) -> frozenset[str]:
        """The shown columns that fix a row, not computed over rows."""
        return frozenset(
            a
            for a in self.demanded
            if (c := self.environment.concepts.get(a)) is not None
            and c.derivation
            not in (Derivation.AGGREGATE, Derivation.WINDOW, Derivation.CONSTANT)
        )

    @cached_property
    def root_like(self) -> frozenset[str]:
        return self.materialized_roots | self.pinned_probes | self.scan_computed

    def node_of(self, concept: BuildConcept, label: str = "") -> str:
        """The node `concept` occupies when walked under `label`."""
        return node_id(
            _effective_label(concept, label, self.root_like), concept.address
        )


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
    beside_sets: Collection[str],
    conditioned: Mapping[str, str] | None = None,
) -> bool:
    """A WHERE value no barrier of the statement's rows consumed: each reader
    is a set's, or (`conditioned`) a shown filter's condition's."""
    return all(
        attrs[succ].existence_only
        or not _total_beside_a_set(src, attrs, beside_sets)
        and _feeds_only_sets(graph, edges, attrs, succ, shown, set(), conditioned)
        for succ in graph.successors(src)
    )


def _total_beside_a_set(
    node: str, attrs: dict[str, ConceptAttrs], beside_sets: Collection[str]
) -> bool:
    """A `by *` total an atom reads beside a membership (`total > x or tag in
    <set>`): backfilled onto the statement's rows, its scan finds no plan. In
    an atom of its own it gates them (`Filters.total_gate_reaches_the_rows`)."""
    return (
        ALL_ROWS_ADDRESS in attrs[node].grain_components
        and attrs[node].address in beside_sets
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


def _grain_off_its_readers(
    concept: BuildConcept, grain: frozenset[str], environment: BuildEnvironment
) -> frozenset[str]:
    """A set written in a select target's `?` claims that select's grain, the
    filtered column it gates among it (`select tree_id, city ? city in (<set>)
    as f`: the set's grain names `f`). The column reads the set, so it is no
    key of it: planned standalone at that grain, the set would ask for the
    column that asks for it (`Filters.value_is_no_finer_than_its_reader`).
    Beside that reader, neither is a column reading another set: planned at it,
    that set asks for this one's reader in turn (`Filters.sets_key_no_readers`,
    256563)."""
    sets_read = {
        address: lineage_existence_parts(reader)[0]
        for address in grain
        if (reader := environment.concepts.get(address)) is not None
    }
    readers = {a for a, sets in sets_read.items() if concept.address in sets}
    if readers:
        readers |= {a for a, sets in sets_read.items() if sets}
    return grain - readers if readers else grain


def _add_concept(concept: BuildConcept, walk: _Walk, label: str = "") -> None:
    """Walk lineage from a concept toward its roots, under a fixed label.

    The label encodes (scope, phase): scope is "" for the outer query / the
    rowset name for rowset internals; phase is "blank" by default, or
    "condition" via the ``@condition`` suffix. The same concept reached from
    the SELECT walk and from the WHERE walk thus lands in two separate nodes
    (the WHERE one is d1, the SELECT one keeps its derivation-driven label);
    the depth falls out of the label.

    A concept in `materialized_roots` is treated as a ROOT leaf: its lineage is
    not walked (a datasource materializes it directly), and its node carries
    `derivation=ROOT` so the group graph buckets it into a datasource scan.

    A concept in `pinned_probes` (a presence probe over a datasource-bound
    key-group member) also carries `derivation=ROOT` (it must be computed on
    its member's own scan, so it belongs in the ROOT bucket where `plan_source`
    pins it per side) but its lineage IS walked: the probe's argument is the
    group's axis key, which the plan still needs as the join spine."""
    environment = walk.environment
    graph = walk.graph
    datasources = walk.datasources
    datasource_addresses = walk.datasource_addresses
    alternatives = _alternative_origins(concept, environment, datasource_addresses)
    use_hub = len(alternatives) >= 2
    if not use_hub:
        # 0 or 1 genuine alternative: substitute the (satisfiable) origin in
        # place. A same-address origin (recursive-merge demotion) and a single
        # struct-field arm both take this path: no hub, no resolution pass.
        origin = _resolve_pseudonym_origin(concept, environment, datasource_addresses)
        if origin is not None:
            concept = origin
    root_like = walk.root_like
    is_materialized_root = concept.address in walk.materialized_roots
    computed_on_scan = concept.address in walk.pinned_probes | walk.scan_computed
    eff_label = _effective_label(concept, label, root_like)
    nid = node_id(eff_label, concept.address)
    if nid in graph:
        return
    # Surface the aggregate's grouping mode (STANDARD / ROLLUP / CUBE /
    # GROUPING_SETS) so downstream group-partitioning can split distinct
    # modes into their own buckets: two AGGREGATEs sharing grain but
    # using different grouping modes need separate CTEs (one emits GROUP
    # BY, the other GROUP BY ROLLUP).
    grouping_mode: AggregateGroupingMode | None = None
    if not is_materialized_root and isinstance(concept.lineage, BuildAggregateWrapper):
        grouping = environment.pass_of(concept)
        grouping_mode = (
            grouping.mode if grouping is not None else AggregateGroupingMode.STANDARD
        )
    # Rowset identity: every handle of one rowset shares a row population (the
    # rowset is one sub-query, planned in full by `gen_rowset`), so the rowset
    # grouping rule buckets them into a single boundary group by name. This
    # holds for multiselect (merge/align) rowsets too: the arms and any
    # cross-arm HAVING are resolved inside `resolve_rowset`, so the outer
    # boundary must NOT fragment per-grain (each boundary would expose only a
    # subset of handles, and the FINAL merge could not source the rest).
    rowset_name = None
    if isinstance(concept.lineage, BuildRowsetItem):
        rowset_name = concept.lineage.rowset.name
    elif concept.derivation in (Derivation.TVF_UNION, Derivation.MULTISELECT):
        # A demanded multiselect/union OUTPUT itself (`local._combined_sort_k`,
        # e.g. the ORDER-BY carry of a union column the select groups away)
        # has no independent source: only the boundary wrapping the multiselect
        # can produce it. Tag it with that rowset so it buckets into the
        # boundary and `resolve_rowset` exposes it as a demanded content.
        for handle_concept in environment.concepts.values():
            hlineage = handle_concept.lineage
            if (
                isinstance(hlineage, BuildRowsetItem)
                and hlineage.content.address == concept.address
            ):
                rowset_name = hlineage.rowset.name
                break
    elif is_presence_probe(concept.address):
        # A presence probe over a ROWSET member has no datasource to pin to:
        # its value must be computed INSIDE the member's rowset boundary,
        # pre-merge (post-merge the member reads as the fused group coalesce,
        # never NULL). Tag it with the member's rowset so the rowset grouping
        # rule buckets it into that boundary and `resolve_rowset` discharges it
        # as an obligation output.
        member = probe_member_address(concept.address, environment)
        member_concept = environment.concepts.get(member) if member else None
        if member_concept is not None:
            rowset_name = _rowset_of(member_concept)
    is_rename = (
        isinstance(concept.lineage, BuildFunction)
        and concept.lineage.operator == FunctionType.ALIAS
    )
    out_grain = frozenset(concept.grain.components) if concept.grain else frozenset()
    if concept.derivation == Derivation.FILTER and concept.address in walk.demanded:
        out_grain = _grain_off_its_readers(concept, out_grain, environment)
    if not is_materialized_root and derived_key(concept):
        # A derived key's values are its own grain, but the stream deriving it
        # holds one per input row, and pairs with its siblings on those rows'
        # keys (`crown2` by `cls` and `genus` joins back to the trees on both).
        out_grain = derived_key_inputs(concept, environment.concepts)
    if not is_materialized_root:
        out_grain = axis_scalar_reads(concept, environment) or out_grain
    if _scalar_of_materialized(concept, walk.materialized_roots, environment):
        out_grain = frozenset()
    if (
        not is_materialized_root
        and concept.derivation == Derivation.AGGREGATE
        and environment.scoped_join_key_groups
    ):
        out_grain = _aggregate_authored_grain(concept, out_grain, environment)
    aggregate_input_grain = (
        frozenset()
        if is_materialized_root
        else _aggregate_input_grain(concept, environment, out_grain)
    )
    # re-aggregated from a partial: it reads that partial's rows, not its
    # function's own arguments
    reaggregated = (
        not is_materialized_root and concept.address in environment.partial_sources
    )
    # Under a STATEMENT-scoped join to a ROWSET, an aggregate whose inputs
    # ride the relation reads them per relation row: a `union join` axis pairs
    # its input stream, a relation the `by` names widens its grain. Global
    # `merge` identities pair INNER 1:1 and are excluded, as are GLOBAL
    # aggregates (empty/all_rows grain: presence counts stay one total row
    # over the joined relation, never per-axis).
    dimension_grain = {addr for addr in out_grain if addr != ALL_ROWS_ADDRESS}
    coalesced_axis: frozenset[str] = frozenset()
    # A global aggregate reads the joined axis too when its value there differs
    # from one side's: over a NULL-absorbing expression (`sum(coalesce(b.x,
    # -1))`), or over a member itself, which reads as the coalesced axis
    # (`count(b.k)` counts the axis, as `select b.k` projects it).
    if (
        not is_materialized_root
        and concept.derivation == Derivation.AGGREGATE
        and (
            dimension_grain
            or (not reaggregated and null_sensitive(concept))
            or _aggregates_a_coalescing_member(concept, environment)
            or _where_keeps_padded_rows(concept, aggregate_input_grain, walk)
        )
        # A grouping()/grouping_id() identity is a key of its pass, not a row
        # reader: widening it from its own argument (a grouping key) names
        # columns the pass never groups (BinderException).
        and not is_grouping_identity(concept)
        and aggregate_input_grain
    ):
        widen, coalesced_axis = _aggregate_axis_members(
            concept,
            environment,
            aggregate_input_grain,
            out_grain,
            # a key test keeps the padded rows a count reads as 0; any other
            # aggregate is NULL on them, as off the side's own rows, unless a
            # window ranks the rows the test keeps (2553)
            _where_reads_padding(
                concept,
                aggregate_input_grain,
                walk,
                concept.address in walk.window_reads,
                joined_fd_closure(environment, out_grain | (concept.keys or set())),
            ),
        )
        out_grain |= widen
        aggregate_input_grain |= coalesced_axis
    graph.add_node(nid)
    walk.attrs[nid] = ConceptAttrs(
        address=concept.address,
        label=eff_label,
        derivation=(
            Derivation.ROOT
            if (is_materialized_root or computed_on_scan)
            else concept.derivation
        ),
        purpose=concept.purpose,
        granularity=concept.granularity,
        depth_label=classify_depth(concept, eff_label, root_like),
        grain_components=out_grain,
        grouping_mode=grouping_mode,
        rowset_name=rowset_name,
        aggregate_input_grain=aggregate_input_grain,
        aggregate_distinct_rewritable=(
            bool(aggregate_input_grain)
            and not reaggregated
            and _aggregate_distinct_rewritable(
                concept, datasources, aggregate_input_grain, out_grain
            )
        ),
        aggregate_partial_keys=(
            _aggregate_partial_keys(concept, datasources)
            if aggregate_input_grain
            else frozenset()
        ),
        counted_key=(
            counted.address
            if not reaggregated and (counted := _counted_key(concept))
            else None
        ),
        aggregate_operator=(
            (
                rollup_reaggregate(concept)
                if reaggregated
                else concept.lineage.function.operator
            )
            if isinstance(concept.lineage, BuildAggregateWrapper)
            else None
        ),
        fixed_grain=isinstance(concept.lineage, BuildAggregateWrapper)
        and not concept.lineage.grain_inherited,
        grain_pin_anchors=_grain_pin_anchors(concept),
        keys=frozenset(concept.keys or set()),
        binding_determinants=_binding_determinants(concept.address, datasources),
        pseudonyms=frozenset(concept.pseudonyms),
        is_rename=is_rename,
    )

    # Materialized root: a datasource provides this concept directly (a
    # precomputed/summary table), so stop here exactly like a ROOT leaf;
    # walking its lineage would re-derive it from base instead.
    if is_materialized_root:
        return

    # Rowset boundary: a ROWSET concept is the outer's "handle" on a
    # sub-query. From the outer graph's perspective it's a leaf; the actual
    # lineage lives inside the rowset's inner select, planned separately.
    # Stopping here is what prevents an outer BASIC group from absorbing the
    # rowset's internal BASIC computations and forming a group-level cycle.
    if concept.derivation == Derivation.ROWSET:
        return

    # Multiple distinct derivable origins: emit each as a mutually-exclusive
    # ALTERNATIVE parent of this bare-key hub (`local.a` reachable via `uA.a` OR
    # `uB.a`). `resolve_alternatives` (run before the group graph) keeps the
    # cheapest satisfiable arm and contracts the hub away, so every downstream
    # pass sees a single ordinary lineage parent.
    if use_hub:
        for origin in alternatives:
            _add_concept(origin, walk, label)
            add_edge(
                graph,
                walk.edges,
                walk.node_of(origin, label),
                nid,
                EdgeKind.LINEAGE,
                alt_group=concept.address,
            )
        return

    # Per-derivation upstream fetcher (see `_UPSTREAM`): everything the
    # fetcher returns is a real lineage dependency; the concept's input
    # CTE has to contain it for this node to render correctly. An
    # aggregate's grain keys aren't optional metadata; they're what keeps
    # row identity intact through the SUM. Same story for window
    # partition keys and filter property keys. So every fetcher result
    # gets a lineage edge, not just `concept_arguments`.
    upstreams = upstream_concepts(concept, environment)
    upstreams.extend(_rowset_key_handles(concept, upstreams, environment))
    # A BASIC whose grain is the coalesced axis of a rowset-crossing preserving
    # relation reads the COMPLETED axis row: a null-sensitive scalar
    # (`coalesce(web.qty, 0) + ...`) computed on only the sides it reads gets
    # NULL-padded by the merge above instead of evaluating on the padded row
    # (a customer present on one side only comes back NULL, not 0). Wire the
    # axis member itself as an upstream so the axis-owning boundary parents
    # this group and the completion merge sits below the computation.
    #
    # A pure rename needs the same upstream for a different reason: it projects
    # to its alias alone, so the axis its source binds never reaches the FINAL
    # merge and that join goes keyless (`select rs.k, dim.attr as a subset join
    # rs.k = dim.key`).
    # A presence probe reads its own side's member, never the axis.
    if (
        not is_materialized_root
        and concept.derivation == Derivation.BASIC
        and environment.scoped_join_key_groups
        and not is_presence_probe(concept.address)
    ):
        upstream_addrs = {u.address for u in upstreams}
        scoped = _statement_scoped_relation_members(environment)
        # Under a `union join` every side null-extends, so a NULL-absorbing
        # scalar, or one reading a member (the coalesced axis: `upper(r.k)`
        # on a row of `t` alone), reads the axis from each side.
        coalescing = environment.domain_graph.coalescing_relation_members()
        reads = _axis_reads(concept, environment) & coalescing
        if not null_sensitive(concept) and not reads:
            coalescing = set()
        for addr in sorted((out_grain | reads) & scoped):
            if not _relation_crosses_row_shape_barrier(addr, environment):
                continue
            relation = {addr} | (
                _relation_mates(addr, environment) & coalescing
                if addr in coalescing
                else set()
            )
            for member in sorted(relation - upstream_addrs):
                axis = environment.concepts.get(member)
                if axis is not None:
                    upstreams.append(axis)
                    upstream_addrs.add(member)
        # A rename of a `union join` member is the coalesced axis, as the bare
        # member is; its build grain is empty (the alias collapses onto the
        # member), so the axis is read off its source, from every side.
        upstreams.extend(
            c
            for c in renamed_coalescing_relation(concept, environment)
            if c.address not in upstream_addrs
        )
    # The `union join` axis an aggregate's input pairs on is read from every
    # side, so each side's scan parents the aggregate.
    upstream_addrs = {u.address for u in upstreams}
    upstreams.extend(
        _known_concepts(sorted(coalesced_axis - upstream_addrs), environment)
    )
    upstream_labels = _upstream_labels(concept, upstreams, label, environment)
    for upstream, upstream_walk_label in zip(upstreams, upstream_labels):
        # Substitute here too so the edge wires to the origin's node (the
        # recursive call below adds the origin, not the bare key); otherwise
        # the bare key gets an implicit graph node with no attrs entry. A
        # genuine multi-alternative upstream is left as the bare key: its
        # recursion builds the hub, and the edge below wires to that hub.
        if len(_alternative_origins(upstream, environment, datasource_addresses)) < 2:
            upstream = (
                _resolve_pseudonym_origin(upstream, environment, datasource_addresses)
                or upstream
            )
        _add_concept(upstream, walk, upstream_walk_label)
        add_edge(
            graph,
            walk.edges,
            walk.node_of(upstream, upstream_walk_label),
            nid,
            EdgeKind.LINEAGE,
        )


# ---------------------------------------------------------------------------
# Alternative (pseudonym-hub) resolution
#
# A bare key with 2+ distinct derivable origins is added as a HUB with one
# ALTERNATIVE-tagged lineage edge per arm (`_add_concept`). These functions
# collapse every hub to a single arm BEFORE the group graph is built, so the
# AND-only downstream never sees an OR. Selection is cost-aware (reuse scans
# already in the query) and deterministic, and correlated hubs converge on a
# shared source because each pick folds its scan footprint into `committed`.
# ---------------------------------------------------------------------------


def _is_datasource_node(
    attrs: dict[str, ConceptAttrs], nid: str, datasource_addresses: frozenset[str]
) -> bool:
    a = attrs.get(nid)
    return (
        a is not None
        and a.derivation == Derivation.ROOT
        and a.address in datasource_addresses
    )


def _lineage_ancestors(
    graph: nx.DiGraph, edges: EdgeMap, node: str, *, follow_alt: bool = True
) -> set[str]:
    """Ancestors of `node` reachable purely through LINEAGE edges (optionally
    excluding ALTERNATIVE-tagged ones, to walk only the committed backbone)."""
    seen: set[str] = set()
    stack = [node]
    while stack:
        n = stack.pop()
        for p in graph.predecessors(n):
            if p in seen:
                continue
            ea = edges.get((p, n))
            if ea is None or ea.kind != EdgeKind.LINEAGE:
                continue
            if not follow_alt and ea.alt_group is not None:
                continue
            seen.add(p)
            stack.append(p)
    return seen


def _datasource_footprint(
    graph: nx.DiGraph,
    edges: EdgeMap,
    attrs: dict[str, ConceptAttrs],
    node: str,
    datasource_addresses: frozenset[str],
) -> set[str]:
    """The datasource scans an arm pulls in: its datasource-bound ROOT lineage
    ancestors (inclusive). This is read off the already-built graph, not a
    re-derivation of source-resolution logic."""
    return {
        n
        for n in (_lineage_ancestors(graph, edges, node) | {node})
        if _is_datasource_node(attrs, n, datasource_addresses)
    }


def _remove_node(graph: nx.DiGraph, edges: EdgeMap, n: str) -> None:
    for p in list(graph.predecessors(n)):
        edges.pop((p, n), None)
    for s in list(graph.successors(n)):
        edges.pop((n, s), None)
    graph.remove_node(n)


def _backbone_datasource_nodes(
    graph: nx.DiGraph,
    edges: EdgeMap,
    attrs: dict[str, ConceptAttrs],
    datasource_addresses: frozenset[str],
    sink_ids: set[str],
) -> set[str]:
    """Datasource scans the query already performs along NON-alternative
    lineage: the context an arm's cost is measured against. An arm reusing one
    of these adds no new scan."""
    roots: set[str] = set()
    for sink in sink_ids:
        if sink not in graph:
            continue
        for anc in _lineage_ancestors(graph, edges, sink, follow_alt=False) | {sink}:
            if _is_datasource_node(attrs, anc, datasource_addresses):
                roots.add(anc)
    return roots


def _pick_alternative(
    alts: list[str],
    graph: nx.DiGraph,
    edges: EdgeMap,
    attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    datasource_addresses: frozenset[str],
    committed: set[str],
) -> str:
    """Score each arm and keep the best: satisfiable first, then maximal reuse of
    already-committed scans, then fewest new scans, then shallowest, then lowest
    address (deterministic). `max` returns the first of equal-key elements, so
    iterating address-sorted makes ties resolve to the lowest address."""

    def key(nid: str) -> tuple[int, int, int, int]:
        origin = environment.alias_origin_lookup.get(attrs[nid].address)
        satisfiable = origin is not None and concept_satisfiable(
            origin, set(datasource_addresses)
        )
        fp = _datasource_footprint(graph, edges, attrs, nid, datasource_addresses)
        return (
            1 if satisfiable else 0,
            len(fp & committed),
            -len(fp - committed),
            -len(_lineage_ancestors(graph, edges, nid)),
        )

    return max(sorted(alts), key=key)


def _contract_hub(
    graph: nx.DiGraph, edges: EdgeMap, hub: str, winner: str, sinks: set[str]
) -> None:
    """Redirect the hub's successors onto the chosen arm, then drop the hub. A
    hub that was itself a sink hands its sink role to the winner."""
    for succ in list(graph.successors(hub)):
        ea = edges.get((hub, succ))
        kind = ea.kind if ea is not None else EdgeKind.LINEAGE
        if succ != winner and not graph.has_edge(winner, succ):
            add_edge(graph, edges, winner, succ, kind)
    hub_is_sink = hub in sinks
    _remove_node(graph, edges, hub)
    if hub_is_sink:
        sinks.discard(hub)
        sinks.add(winner)


def _prune_orphan_branch(
    graph: nx.DiGraph, edges: EdgeMap, start: str, sinks: set[str]
) -> None:
    """Drop a losing arm: the start node and any lineage ancestor that, having
    lost its only consumer, now feeds nothing. Cascades up but stops at nodes
    still shared with a surviving arm (they keep another successor) and never
    removes a sink."""
    if start not in graph:
        return
    candidates = {start} | _lineage_ancestors(graph, edges, start)
    changed = True
    while changed:
        changed = False
        for n in list(candidates):
            if n not in graph or n in sinks:
                continue
            if graph.out_degree(n) == 0:
                _remove_node(graph, edges, n)
                candidates.discard(n)
                changed = True


def resolve_alternatives(
    graph: nx.DiGraph,
    edges: EdgeMap,
    attrs: dict[str, ConceptAttrs],
    environment: BuildEnvironment,
    datasource_addresses: frozenset[str],
    sink_ids: set[str],
) -> None:
    """Collapse every pseudonym hub to its cheapest satisfiable arm.

    Hubs are processed in a stable order; each pick folds its scan footprint into
    `committed`, so correlated hubs (two struct fields drawn from the same pair
    of arrays) converge on one array rather than scanning both. Afterward no
    ALTERNATIVE-tagged edge remains and the graph is AND-only again."""
    hubs = sorted({v for (_, v), a in edges.items() if a.alt_group is not None})
    if not hubs:
        return
    sinks = set(sink_ids)
    committed = _backbone_datasource_nodes(
        graph, edges, attrs, datasource_addresses, sinks
    )
    for hub in hubs:
        if hub not in graph:
            continue
        alts = sorted(
            p
            for p in graph.predecessors(hub)
            if (ea := edges.get((p, hub))) is not None and ea.alt_group is not None
        )
        if not alts:
            continue
        winner = _pick_alternative(
            alts, graph, edges, attrs, environment, datasource_addresses, committed
        )
        committed |= _datasource_footprint(
            graph, edges, attrs, winner, datasource_addresses
        )
        _contract_hub(graph, edges, hub, winner, sinks)
        for loser in alts:
            if loser != winner:
                _prune_orphan_branch(graph, edges, loser, sinks)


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
    two stages; `_validate_staged_where` (parsing/v2/select_finalize.py) owns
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
        and attrs[src].rowset_name != attrs[dst].rowset_name
    )


_ROW_SCALAR_DERIVATIONS = (Derivation.ROOT, Derivation.BASIC, Derivation.CONSTANT)


def _is_row_scalar(
    graph: nx.DiGraph, edges: EdgeMap, attrs: dict[str, ConceptAttrs], nid: str
) -> bool:
    return all(
        attrs[n].derivation in _ROW_SCALAR_DERIVATIONS
        for n in {nid, *_lineage_ancestors(graph, edges, nid)}
    )


def _whole_grain_determines(
    environment: BuildEnvironment, grain: frozenset[str], address: str
) -> bool:
    """`grain` determines `address` and no proper subset of it does: the value
    belongs to the grain's own row (a fact property, a dimension behind a
    foreign key the fact binds), not to one of its keys' dimension tables.

    `covers`, not `determines`: hosting reads the value off the grain's rows,
    so those rows must hold its whole domain as well as fix it uniquely."""
    graph = environment.domain_graph
    return graph.covers(grain, address) and not any(
        graph.determines(grain - {key}, address) for key in grain
    )


def _host_outputs_on_row_preserving_aggregates(
    mandatory_list: list[BuildConcept], walk: _Walk
) -> None:
    """Widen the grouping grain of an aggregate that reduces nothing with the
    select outputs only its whole grain determines.

    An aggregate's `by` is FD-minimal (`Factory._fd_minimal_lineage`), so
    `state` beside `sum(net_paid)` at the fact grain `(item, ticket)` is an
    output, not a grouping key. When the grain also determines the aggregate's
    input grain, its input rows are already one per group: carrying the column
    through the GROUP BY is free, while sourcing it apart re-reads the one
    table keyed by that grain, which is the fact being aggregated. An aggregate
    that truly reduces keeps the split, and joins the dimension after its rows
    collapse; so does a column one grain key alone determines (`brand` by
    `item`), which joins from that key's own table.

    A covered KEY hosts like any value (`order_id` beside `sum(qty)` at
    `item_id`). It makes the grouping grain two-keyed, which is only safe
    because a two-`~` span keeps its extension families apart on its own."""
    environment = walk.environment
    graph = walk.graph
    edges = walk.edges
    attrs = walk.attrs
    hosts = [
        nid
        for nid, node in attrs.items()
        if node.label == ""
        and node.derivation == Derivation.AGGREGATE
        and node.grouping_mode == AggregateGroupingMode.STANDARD
        and node.grain_components
        and node.aggregate_input_grain
        and all(
            environment.domain_graph.determines(node.grain_components, addr)
            for addr in node.aggregate_input_grain - node.grain_components
        )
    ]
    if not hosts:
        return
    candidates = [
        (nid, concept)
        for concept in mandatory_list
        if (nid := walk.node_of(concept)) in attrs
        and _is_row_scalar(graph, edges, attrs, nid)
    ]
    for host in hosts:
        grain = attrs[host].grain_components
        # a value a source stores at its own grain (`max(h) by form` off a
        # summary) scans as a ROOT, but joins only to rows that hold its keys:
        # a host over rows, or over another stored value at that same grain
        over_rows = not any(
            attrs[n].address in walk.materialized_roots
            for n in _lineage_ancestors(graph, edges, host)
        )
        riders = [
            nid
            for nid, concept in candidates
            if attrs[nid].address not in grain
            and (
                over_rows
                or concept.derivation != Derivation.AGGREGATE
                or concept.grain.components == grain
            )
            and _whole_grain_determines(environment, grain, attrs[nid].address)
        ]
        attrs[host].grain_components = grain | {attrs[nid].address for nid in riders}
        for nid in riders:
            if not graph.has_edge(nid, host):
                add_edge(graph, edges, nid, host, EdgeKind.LINEAGE)


def _stamp_determining_key_roots(
    attrs: dict[str, ConceptAttrs], environment: BuildEnvironment
) -> None:
    """Record, on each ROOT the query reads without naming its keys, the KEY
    roots of the same scope that jointly determine it.

    Root bucketing co-sources a property with its declared key, which is one FD
    step. `state` beside `(item, ticket)` hangs off the fact through
    `customer -> address`, none of which the query names, so without the chain
    it reads as unrelated to the fact and is scanned alone, keyless."""
    roots_by_label: dict[str, list[ConceptAttrs]] = defaultdict(list)
    for node_attrs in attrs.values():
        if node_attrs.derivation == Derivation.ROOT:
            roots_by_label[node_attrs.label].append(node_attrs)
    for roots in roots_by_label.values():
        present = {root.address for root in roots}
        keys = sorted(root.address for root in roots if root.purpose == Purpose.KEY)
        for root in roots:
            if root.keys & present:
                continue
            kept = [key for key in keys if key != root.address]
            if not kept or not strict_fd_determines(
                environment, set(kept), root.address
            ):
                continue
            for key in list(kept):
                rest = [k for k in kept if k != key]
                if rest and strict_fd_determines(environment, set(rest), root.address):
                    kept = rest
            root.determining_key_roots = frozenset(kept)


def _lineage_leaves(concepts: list[BuildConcept]) -> list[BuildConcept]:
    """The rowset handles and ROOT concepts ``concepts`` read, walking lineage."""
    leaves: list[BuildConcept] = []
    seen: set[str] = set()
    stack = list(concepts)
    while stack:
        concept = stack.pop()
        if concept.address in seen:
            continue
        seen.add(concept.address)
        if isinstance(concept.lineage, BuildRowsetItem) or concept.lineage is None:
            leaves.append(concept)
            continue
        stack.extend(concept.lineage.concept_arguments)
    return leaves


def _add_rowset_handle_relations(
    mandatory_list: list[BuildConcept], conditions: list[BuildWhereClause], walk: _Walk
) -> None:
    """A statement join on a demanded rowset's handle (`union join ticket =
    rs.t`) is a RELATION edge from the other side's member to the handle leaf,
    as a collapsed key would be for two scans. The rowset stays an island: the
    handle is a leaf, never walked. Only when the statement reads beside the
    rowset: a select of the rowset alone reads its rows alone. A rowset the
    WHERE alone reads is a condition source, paired through its feeder."""
    environment = walk.environment
    graph = walk.graph
    attrs = walk.attrs
    leaves = _lineage_leaves(
        [
            *mandatory_list,
            *(c for clause in conditions for c in clause.concept_arguments),
        ]
    )
    rowsets = {_rowset_of(c) for c in _lineage_leaves(mandatory_list)} - {None}
    if not rowsets or all(isinstance(c.lineage, BuildRowsetItem) for c in leaves):
        return
    statement = _statement_scoped_relation_members(environment)
    for canonical, members in sorted(environment.scoped_join_key_groups.items()):
        relation = {canonical, *members}
        if not relation & statement:
            continue
        concepts = [
            c for addr in sorted(relation) if (c := environment.concepts.get(addr))
        ]
        handles = [c for c in concepts if _rowset_of(c) in rowsets]
        mates = [c for c in concepts if c.derivation == Derivation.ROOT]
        for handle in handles:
            handle_nid = node_id("", handle.address)
            for concept in (handle, *mates):
                nid = node_id("", concept.address)
                added = nid not in graph
                _add_concept(concept, walk)
                if added and nid in attrs:
                    attrs[nid].relation_only = True
            for mate in mates:
                mate_nid = node_id("", mate.address)
                if (
                    handle_nid in graph
                    and mate_nid in graph
                    and not graph.has_edge(mate_nid, handle_nid)
                ):
                    add_edge(graph, walk.edges, mate_nid, handle_nid, EdgeKind.RELATION)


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


def _constrain_aggregates_by_root_conditions(
    walk: _Walk, row_arg_addresses: set[str]
) -> None:
    """A WHERE on a ROOT column filters the rows an outer aggregate reads unless
    the aggregate's grain decides it. An aggregate over roots shares its input
    scan with the WHERE's roots (root partitioning co-sources them); one that
    reads no root (a rowset paired on a declared join) has nothing else making
    the WHERE's scan a row parent, and the WHERE could only filter its output.
    One over literals alone (`sum(1)`) reads no rows for the WHERE to filter."""
    environment = walk.environment
    graph = walk.graph
    edges = walk.edges
    attrs = walk.attrs
    lineage = lineage_subgraph(graph, edges)
    for address in sorted(row_arg_addresses):
        concept = environment.concepts.get(address)
        if concept is None or concept.derivation != Derivation.ROOT:
            continue
        src = node_id(_effective_label(concept, "", walk.root_like), address)
        if src not in graph:
            continue
        for dst, node in attrs.items():
            if (
                node.label != ""
                or node.derivation != Derivation.AGGREGATE
                or node.depth_label != DepthLabel.D0
                or dst == src
                or graph.has_edge(src, dst)
                or src in nx.ancestors(graph, dst)
                or any(
                    attrs[a].derivation == Derivation.ROOT
                    for a in nx.ancestors(lineage, dst)
                )
            ):
                continue
            aggregate = environment.concepts.get(node.address)
            if (
                aggregate is None
                or literal_producible(aggregate)
                or decided_at_output_grain(address, [aggregate], environment)
            ):
                continue
            add_edge(graph, edges, src, dst, EdgeKind.LINEAGE)
    _constrain_aggregates_by_merged_expansions(graph, edges, attrs, row_arg_addresses)


def _constrain_aggregates_by_merged_expansions(
    graph: nx.DiGraph,
    edges: EdgeMap,
    attrs: dict[str, ConceptAttrs],
    row_arg_addresses: set[str],
) -> None:
    """A WHERE on a key an `unnest` is merged into reads the element on the
    rows the unnest expands: the merge is the only relation between that key
    and those rows. An aggregate over them reads the expansion as a row
    parent, so the WHERE filters its input rows rather than its output.

    An aggregate that already reads the key per row (grouped by it) has its
    rows related to the key through that same unnest: a second expansion
    beside it would be joined back onto those rows only to read the key
    again."""
    for src, node in list(attrs.items()):
        if src not in graph or node.derivation != Derivation.UNNEST or node.label != "":
            continue
        merged = [
            dst
            for dst in graph.successors(src)
            if edge_kind(edges, src, dst) == EdgeKind.RELATION
            and attrs[dst].address in row_arg_addresses
        ]
        if not merged:
            continue
        for dst, consumer in attrs.items():
            if (
                dst in graph
                and consumer.label == ""
                and consumer.derivation == Derivation.AGGREGATE
                and consumer.depth_label == DepthLabel.D0
                and not graph.has_edge(src, dst)
                and not any(graph.has_edge(key, dst) for key in merged)
            ):
                add_edge(graph, edges, src, dst, EdgeKind.LINEAGE)


def build_concept_graph(
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    conditions: list[BuildWhereClause],
    materialized_roots: frozenset[str] = frozenset(),
    staged_conditions: list[BuildWhereClause] | None = None,
    *,
    datasources: Sequence[BuildDatasource],
    scan_filtered_roots: frozenset[str] = frozenset(),
    coarse_rolled_roots: frozenset[str] = frozenset(),
) -> tuple[nx.DiGraph, dict[str, ConceptAttrs], EdgeMap]:
    """Build the concept-level DAG. Constraint edges (d1->d0) record the
    invariant that filter inputs must be available above any row-shape barrier
    that consumes their filtered output.

    ``datasources`` are the scope's bindings this graph is built over: the
    reference graph's for a plan, the bindings as authored for the pin-heal
    that decides them.

    A ROWSET concept is walked as a leaf (no lineage edges) by `_add_concept`:
    its inner select is a self-contained sub-query planned recursively by
    `gen_rowset`, so the inner lineage never enters this graph and the outer
    query's BASIC groups stay independent of any rowset's internal BASICs
    (which `partition_basics_by_signature` would otherwise bucket together,
    forming a group-level cycle through the rowset)."""
    graph: nx.DiGraph = nx.DiGraph()
    edges: EdgeMap = {}
    attrs: dict[str, ConceptAttrs] = {}
    datasource_addresses = frozenset(
        c.address for ds in datasources for c in ds.output_concepts
    )
    walk = _Walk(
        environment=environment,
        graph=graph,
        edges=edges,
        attrs=attrs,
        datasources=datasources,
        materialized_roots=materialized_roots,
        datasource_addresses=datasource_addresses,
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
        window_reads=_window_reads(mandatory_list, environment),
    )
    # Outer SELECT: blank-phase label "".
    for concept in mandatory_list:
        _add_concept(concept, walk)
    _host_outputs_on_row_preserving_aggregates(mandatory_list, walk)
    # Outer WHERE: condition-phase label "@condition". The same concept that
    # also appears in the SELECT gets a separate node here, so depth labels
    # are never retro-promoted. A later `then where` stage's
    # cross-row computation walks under a stage-qualified condition label
    # instead: its input population differs per stage, so its lineage subtree
    # (and its root_d1 feeder, downstream) must not be shared across stages.
    staged_labels = _staged_condition_labels(conditions, staged_conditions)
    for clause in conditions:
        for concept in clause.concept_arguments:
            resolved = _resolved(concept, environment)
            base_label = staged_labels.get(resolved.address, _condition_label(""))
            # An argument sourced only inside union arms is a filter on those
            # arms' rows: walk it under each arm's scope so its atom hosts on
            # the arm's own scan (see `_arm_scopes_sourcing`).
            stage = condition_stage_of_label(base_label)
            walk_labels = [
                (
                    stage_condition_label(scope, stage)
                    if stage is not None
                    else _condition_label(scope)
                )
                for scope in _arm_scopes_sourcing(resolved, environment, attrs)
            ] or [base_label]
            for walk_label in walk_labels:
                _add_concept(resolved, walk, walk_label)

    # Unreferenced rowset-handle key-group mates of demanded members (see
    # `_unsourced_relation_mates`): without a node here the mate's rowset never
    # enters the plan and the relation axis collapses to one side's domain.
    for mate in _unsourced_relation_mates(mandatory_list, conditions, environment):
        _add_concept(mate, walk)

    # A statement-scoped join key authored as a computed expression (`union
    # join rank orders.oid order by orders.amt desc = customers.rnk`) is
    # canonicalized onto the relation's other side by the build-scope merge
    # collapse, leaving the member address a bare redirect whose computed
    # lineage survives only in `alias_origin_lookup`. The axis is an EQUALITY
    # between two different lineages, not two spellings of one lineage, so
    # the collapsed side's computation is still load-bearing: without it the
    # relation has no computable member on its side and the plan degrades to
    # an axis-less cross join. Re-inject every collapsed member's origin as a
    # first-class node; the relation itself (scoped_join_key_groups) supplies
    # the equivalence downstream. Rowset members are untouched; they are
    # carved out of the collapse and their computation lives behind the
    # rowset boundary already.
    #
    # GLOBAL merge members with a computed origin ride the same rail: `merge
    # recursive_parent into root_parent.id` is likewise an equality between two
    # different lineages (the collapsed side's RECURSIVE computation IS the
    # join), so its origin must be re-injected too or the plan degrades to the
    # same cross join. Gated on the relation being DEMANDED (a member is an
    # output or condition arg): a query that merely filters on a side's
    # property (`where parent.label = 'A' select count(id)`) is served by the
    # condition-feeder fallback joining below the consumer, and restructuring
    # its graph into relation-partitioned sides breaks that path (over-count).
    # A global `merge union` is gated the same way: it lives in every
    # statement, not just the ones that read it. Statement relations stay
    # unconditional: declared in the query, always in play.
    if environment.scoped_join_key_groups:
        demanded_addresses = {c.address for c in mandatory_list} | {
            c.address for clause in conditions for c in clause.concept_arguments
        }
        relation_members = set(
            _relation_members_declared_by(
                environment, lambda e: e.scope is EdgeScope.STATEMENT
            )
        )
        gated_members = computed_origin_relation_members(
            environment
        ) | _relation_members_declared_by(
            environment, lambda e: e.null_extends and e.scope is EdgeScope.GLOBAL
        )
        for relation in environment.scoped_join_relations():
            if relation & gated_members and relation & demanded_addresses:
                relation_members |= relation
        for member in sorted(relation_members):
            if member in datasource_addresses:
                continue
            resolved_member = environment.concepts.get(member)
            if resolved_member is None or resolved_member.address == member:
                continue
            origin = environment.alias_origin_lookup.get(member)
            if origin is None or origin.lineage is None:
                continue
            canonical = resolved_member
            _add_concept(origin, walk)
            _add_concept(canonical, walk)
            origin_nid = walk.node_of(origin)
            canonical_nid = walk.node_of(canonical)
            if (
                origin_nid in graph
                and canonical_nid in graph
                and origin_nid != canonical_nid
                and not graph.has_edge(origin_nid, canonical_nid)
            ):
                add_edge(graph, edges, origin_nid, canonical_nid, EdgeKind.RELATION)
        _add_rowset_handle_relations(mandatory_list, conditions, walk)

    # A ROWSET concept stays a leaf in the outer graph (see `_add_concept`):
    # its inner select is a self-contained sub-query that `gen_rowset` plans
    # recursively through v4's own `search_concepts`, so the inner lineage
    # never enters the outer concept/group graph (an inner walk here would
    # miss the inner HAVING and multiselect arms).

    # Filter-nested existence: a semijoin inside a derived FILTER concept
    # (`final_zips <- substring(zips ? zips in substring(p_cust_zip,1,5), 1,
    # 2)`) needs its existence source built as a side-channel subselect, not
    # merged into the filter's row stream. `_upstream_filter` already dropped
    # the existence-only args from the filter's lineage; here each source is
    # walked under the filter node's label and wired with an `existence` edge
    # to the filter so it lands in its own group and renders as `... IN
    # (SELECT src FROM <cte>)`. The source is walked as written, but a stored
    # set (`big` bound beside unbound inputs) still reads as a root.
    existence_walk = _Walk(
        environment, graph, edges, attrs, datasources, materialized_roots
    )
    for nid in list(graph.nodes):
        fconcept = environment.concepts.get(attrs[nid].address)
        if fconcept is None:
            continue
        existence, row_read = lineage_existence_parts(fconcept)
        flabel = attrs[nid].label
        for addr in existence:
            source = environment.concepts.get(addr)
            if source is None:
                continue
            # A set the row also reads (`dx ? x in dx`) is planned twice: the
            # row's value, and the set under the condition phase.
            slabel = (
                _condition_label(flabel)
                if addr in row_read and _split_condition_label(flabel) is None
                else flabel
            )
            _add_concept(source, existence_walk, slabel)
            src_nid = existence_walk.node_of(source, slabel)
            if src_nid in graph and src_nid != nid and not graph.has_edge(src_nid, nid):
                add_edge(
                    graph, edges, src_nid, nid, EdgeKind.EXISTENCE, in_lineage=True
                )

    # Collapse pseudonym hubs to a single arm now: after every `_add_concept`
    # call (so all hubs exist) but before the constraint/existence EDGE passes
    # below, which must see the winning origin node exactly as substitution would
    # have left it. Sinks anchor hub-sink remapping and protect demanded nodes
    # from the losing-arm prune.
    sink_ids: set[str] = set()
    for c in mandatory_list:
        sid = walk.node_of(c)
        if sid in graph:
            sink_ids.add(sid)
    for clause in conditions:
        for cc in clause.concept_arguments:
            resolved = _resolved(cc, environment)
            sid = walk.node_of(
                resolved, staged_labels.get(resolved.address, _condition_label(""))
            )
            if sid in graph:
                sink_ids.add(sid)
    resolve_alternatives(
        graph, edges, attrs, environment, datasource_addresses, sink_ids
    )
    _stamp_determining_key_roots(attrs, environment)

    # Classify how each atom uses its concept arguments. A row-argument
    # gets joined into the consumer's row stream; an existence-argument
    # is consumed via a side-channel subselect (IN/EXISTS) and must never
    # be modeled as JOIN partner. We collect both sets so the constraint
    # and existence edge passes below can flow strictly along the right
    # channel for each address.
    row_arg_addresses: set[str] = set()
    existence_arg_addresses: set[str] = set()
    existence_arg_pairs: list[tuple[str, str]] = []  # (existence_addr, row_addr)
    beside_sets: set[str] = set()
    gate_grains: dict[str, frozenset[str]] = defaultdict(frozenset)
    gate_peers: dict[str, set[str]] = defaultdict(set)
    for clause in conditions:
        for atom in decompose_condition(clause.conditional):
            atom_row_addrs = [c.address for c in atom.row_arguments]
            row_arg_addresses.update(atom_row_addrs)
            if not any(atom.existence_arguments):
                atom_grain = frozenset(
                    k
                    for c in atom.row_arguments
                    if c.is_aggregate and c.grain is not None
                    for k in c.grain.components
                )
                for address in atom_row_addrs:
                    gate_grains[address] |= atom_grain
                    gate_peers[address] |= set(atom_row_addrs) - {address}
            if any(atom.existence_arguments):
                beside_sets.update(atom_row_addrs)
            for arg_group in atom.existence_arguments or ():
                existence_arg_addresses.update(ec.address for ec in arg_group)
            existence_arg_pairs += _existence_row_pairs(atom, atom_row_addrs)
    # Tag nodes that appear only as existence args (not as row args anywhere)
    # so partition_roots can place them in their own scan buckets; they're
    # side-channel subselect sources, not part of the main row stream
    # (`b.order_number` from `a.order_number not in b.order_number`).
    # An output, or a lineage input of another concept (`dx in x` with `dx <-
    # x ? ...`), is read by the row stream too, so it is not existence-only.
    row_stream_reads = {c.address for c in mandatory_list} | {
        attrs[n].address
        for n in graph.nodes
        if any(
            edge_kind(edges, n, succ) != EdgeKind.EXISTENCE
            for succ in graph.successors(n)
        )
    }
    existence_only_addresses = (
        existence_arg_addresses - row_arg_addresses - row_stream_reads
    )
    for n in graph.nodes:
        if attrs[n].address in existence_only_addresses:
            attrs[n].existence_only = True

    # Lineage-level existence sources: the filter-nested pass above wired an
    # EXISTENCE edge from a derived membership's RHS (`auto f <- a in b`: b)
    # to its consumer, but b appears in no statement-WHERE atom, so the
    # address sweep can't see it. The graph itself carries the classification:
    # an address consumed ONLY through EXISTENCE edges and demanded by no sink
    # feeds side-channel subselects exclusively.
    feeds_existence: set[str] = set()
    row_demanded: set[str] = set(row_arg_addresses)
    for n in graph.nodes:
        addr = attrs[n].address
        if n in sink_ids:
            row_demanded.add(addr)
        for succ in graph.successors(n):
            if edge_kind(edges, n, succ) == EdgeKind.EXISTENCE:
                feeds_existence.add(addr)
            else:
                row_demanded.add(addr)
    for n in graph.nodes:
        if attrs[n].address in feeds_existence - row_demanded:
            attrs[n].existence_only = True
    for n in graph.nodes:
        if attrs[n].address in scan_filtered_roots:
            attrs[n].scan_filtered = True
        if attrs[n].address in coarse_rolled_roots:
            attrs[n].coarse_rolled = True

    # Group nodes by scope-and-phase. Condition-phase nodes are d1 by
    # construction; the only d0 candidates live in the matching blank-phase
    # scope. Constraint edges flow strictly from condition-phase ROW-ARG
    # nodes to blank-phase row-shape barriers in the same scope; these
    # are the only d1s that will JOIN into the d0's row stream. A condition
    # concept that only ever appears as an existence-arg gets an explicit
    # `existence` edge instead (below), so the dataflow distinction is
    # carried in the graph rather than recovered later via heuristics.
    # `then where` stage qualifiers collapse into the one condition phase here
    # on purpose: the constraint is "filter inputs sit above the barrier",
    # which every stage's gate owes the barrier alike.
    nodes_by_scope_phase: dict[tuple[str, str], list[str]] = {}
    for n in graph.nodes:
        scope, phase = _scope_and_phase(attrs[n].label)
        nodes_by_scope_phase.setdefault((scope, phase), []).append(n)
    scopes_present = dict.fromkeys(scope for scope, _ in nodes_by_scope_phase)
    for scope in scopes_present:
        condition_nodes = nodes_by_scope_phase.get((scope, "condition"), [])
        d0_blank_nodes = [
            n
            for n in nodes_by_scope_phase.get((scope, "blank"), [])
            if attrs[n].depth_label == DepthLabel.D0
        ]
        for src in condition_nodes:
            src_address = attrs[src].address
            if src_address not in row_arg_addresses:
                continue
            for dst in d0_blank_nodes:
                if _constraint_crosses_rowset(attrs, src, dst):
                    continue
                # A lineage edge already present src→dst is left as-is; the
                # constraint ordering it would carry is implied by the lineage.
                if not graph.has_edge(src, dst):
                    add_edge(graph, edges, src, dst, EdgeKind.CONSTRAINT)

    _constrain_aggregates_by_root_conditions(walk, row_arg_addresses)

    # Existence edges: for each `... IN <subselect>` atom, the existence
    # source must be built and topologically ordered before the host
    # consumer, but its rows never JOIN into the host's row stream; the
    # renderer reads them via a subselect against the source CTE. Mark
    # this with a distinct edge kind so downstream passes (group-edge
    # propagation, JOIN-key projection, strategy parent selection) can
    # treat existence siblings as side-channel, not JOIN partners.
    for existence_addr, row_addr in existence_arg_pairs:
        existence_nid = node_id(_condition_label(""), existence_addr)
        # The row arg may be in either the blank or @condition phase
        # depending on whether it's also a SELECT output, or in a
        # stage-qualified condition phase when it's a later stage's cross-row
        # computation. Connect to whichever exists; the atom's host bucket
        # consumes from there.
        row_candidates = ["", _condition_label("")]
        if row_addr in staged_labels:
            row_candidates.append(staged_labels[row_addr])
        for candidate_label in row_candidates:
            row_nid = node_id(candidate_label, row_addr)
            if (
                existence_nid in graph
                and row_nid in graph
                and existence_nid != row_nid
                and not graph.has_edge(existence_nid, row_nid)
            ):
                add_edge(graph, edges, existence_nid, row_nid, EdgeKind.EXISTENCE)

    # Backfill: if a condition-phase node has no successor (no d0 barrier
    # consumed it), wire a constraint from it to the matching blank-phase
    # mandatory outputs so the condition has somewhere to land (a purely
    # scalar SELECT over row-grain rows has no d0 to absorb the WHERE).
    #
    # Limits:
    #   - skip ROOT-derivation condition nodes (in-scan attributes the
    #     mandatory walk already produces);
    #   - require the node's address to appear as a row argument (existence
    #     args don't need row-stream consumers);
    #   - skip nodes that already have an outgoing edge into the row stream
    #     (one feeding only a membership subselect's set still needs a host).
    mandatory_blank_ids = dict.fromkeys(node_id("", c.address) for c in mandatory_list)
    conditioned = _shown_filter_contents(mandatory_blank_ids, attrs, environment)
    outer_condition_nodes = nodes_by_scope_phase.get(("", "condition"), [])
    eligible = [
        src
        for src in outer_condition_nodes
        if attrs[src].derivation != Derivation.ROOT
        and attrs[src].address in row_arg_addresses
    ]
    backfill = [
        src
        for src in eligible
        if _reaches_only_sets(
            graph, edges, attrs, src, mandatory_blank_ids, beside_sets
        )
    ]
    # reaching a shown filter only through its condition's aggregate, the
    # condition gates the filter's own rows
    through_condition = {
        src
        for src in eligible
        if src not in backfill
        and not _barrier_at_gate_grain(graph, attrs, src, gate_grains)
        and _reaches_only_sets(
            graph,
            edges,
            attrs,
            src,
            mandatory_blank_ids,
            beside_sets,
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
        and gate_peers[attrs[src].address] & held
        and _reaches_only_sets(
            graph,
            edges,
            attrs,
            src,
            mandatory_blank_ids,
            beside_sets,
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
        n in attrs and _groups_rows(graph, edges, attrs, n, environment)
        for n in mandatory_blank_ids
    ):
        backfill += sorted(off_gate_keys)
    # a constant is the same value on every row: the rowed outputs carry a
    # condition its grain has no key for, which it would join on no key (`4`
    # at `big, city` beside `min(height) by species`). Constrained by some of
    # the condition's inputs and not others, it reads a partial gate, so it
    # takes all of them or none.
    unkeyed = {
        dst
        for dst in mandatory_blank_ids
        if dst in graph.nodes
        and attrs[dst].derivation == Derivation.CONSTANT
        and any(
            not attrs[src].grain_components - {ALL_ROWS_ADDRESS}
            <= concept_attr_fd_closure(
                attrs, attrs[dst].grain_components, include_empty_grain=False
            )
            for src in backfill
        )
    }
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

    # Stamp ROOT-leaf nodes with the datasources binding them, so
    # `partition_roots` can relate two roots that share a physical row stream
    # even when the demanded lineage graph never connects them (a fact FK
    # column beside a fact property, each consumed only by its own rename).
    binding_map: dict[str, set[str]] = defaultdict(set)
    columns: dict[str, frozenset[str]] = {}
    for ds in datasources:
        columns[ds.identifier] = frozenset(o.address for o in ds.output_concepts)
        for out in ds.output_concepts:
            binding_map[out.address].add(ds.identifier)
    for n in graph.nodes:
        node_attrs = attrs[n]
        bound_concept = environment.concepts.get(node_attrs.address)
        if bound_concept is not None and bound_concept.lineage is not None:
            continue
        bindings = set(binding_map.get(node_attrs.address, set()))
        for pseudonym in node_attrs.pseudonyms:
            bindings |= binding_map.get(pseudonym, set())
        if bindings:
            node_attrs.datasource_bindings = frozenset(bindings)
            node_attrs.datasource_columns = frozenset().union(
                *(columns[b] for b in bindings)
            )
    return graph, attrs, edges
