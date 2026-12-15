"""Stage A: label the datasource/concept network once, from the environment and
the reference graph.

The ONLY module in the network search that reads build models. Everything above
it reasons over addresses, node names and set relations alone, which is what
makes "the search is pure: it selects sources and reports why, but builds no
StrategyNodes" a structural property rather than a promise.

No QUALITATIVE pruning here: a datasource the conditions disqualify is labeled
SENSITIVE, not removed, so the search can explain itself. Join-REACHABILITY is
the one exception (`_relevant_nodes`): a datasource no chain of shared bindings
connects to any requested address can appear in no cover, no obligation and no
explanation, and labeling a wide environment's every scan costs more than the
search it feeds.
"""

from __future__ import annotations

from dataclasses import dataclass, replace

from trilogy.core.constants import parent_axis_keys
from trilogy.core.enums import (
    ComparisonOperator,
    Derivation,
    FunctionType,
    Granularity,
    Purpose,
)
from trilogy.core.graph_models import (
    ReferenceGraph,
    datasource_has_filter_sensitive_aggregate,
    is_concept_node,
    node_address,
)
from trilogy.core.models.build import (
    BuildAggregateWrapper,
    BuildCaseElse,
    BuildCaseSimpleWhen,
    BuildCaseWhen,
    BuildComparison,
    BuildConcept,
    BuildConditional,
    BuildDatasource,
    BuildFunction,
    BuildGrain,
    BuildParenthetical,
    BuildUnionDatasource,
    BuildWhereClause,
)
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import (
    filter_finer_row_args,
    holds_every_kept_row,
    joined_condition_columns,
    source_rollup_concepts,
)
from trilogy.core.processing.condition_utility import (
    condition_implies,
)
from trilogy.core.processing.functional_dependency import (
    origin_relation_stored,
)
from trilogy.core.processing.join_key_groups import is_join_key_group
from trilogy.core.processing.node_generators.common import (
    relevant_authored_join_pairs,
)
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
    member_binding_datasources,
    probe_member_address,
)
from trilogy.core.processing.scan_partials import scan_partial_addresses
from trilogy.core.processing.v4_helper.network_coalescing import (
    axis_families,
    downgrade_axis_bindings,
    drop_axis_scalar_bindings,
    pin_unoffered_probes,
    probe_owners,
    requested_axis_groups,
)
from trilogy.core.processing.v4_helper.network_model import (
    CONNECTOR_NODE_PREFIX,
    Binding,
    BindingStrength,
    ConditionFit,
    JoinRequirement,
    SourceCandidate,
    SourceNetwork,
    datasource_identifiers,
)
from trilogy.core.processing.v4_helper.projection import (
    inline_scalar,
    origin_inputs_sourceable,
)


def _condition_fit(
    datasource: BuildDatasource | BuildUnionDatasource,
    conditions: BuildWhereClause | None,
    environment: BuildEnvironment,
) -> ConditionFit:
    if conditions is None:
        return ConditionFit.NEUTRAL
    non_partial_for = datasource.non_partial_for
    if non_partial_for is not None and condition_implies(
        conditions.conditional, non_partial_for.conditional
    ):
        return ConditionFit.IMPLIED_EXACT
    # A condition on a property of the grain's keys selects whole groups, so
    # the aggregate is kept (`Cover.joined_case_exact`); the map is only built
    # when the plain check would refuse.
    if (
        isinstance(datasource, BuildDatasource)
        and datasource_has_filter_sensitive_aggregate(datasource, conditions)
        and datasource_has_filter_sensitive_aggregate(
            datasource,
            conditions,
            canonical_to_concept={
                c.canonical_address: c for c in environment.concepts.values()
            },
        )
    ):
        return ConditionFit.SENSITIVE
    return ConditionFit.NEUTRAL


def _emitted_addresses(graph: ReferenceGraph, node: str) -> set[str]:
    """Every address the scan can produce: stored columns plus values it can
    derive inline from complete columns (the graph already carries both as
    datasource edges)."""
    return {
        node_address(neighbor)
        for neighbor in graph.neighbors(node)
        if is_concept_node(neighbor)
    }


def rollup_concepts_by_node(
    terminals: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    conditions: BuildWhereClause | None,
    deferred_conditions: BuildWhereClause | None = None,
) -> dict[str, list[BuildConcept]]:
    """Datasource node -> the requested rollable aggregates it rolls up to
    at THIS request's grain. The graph's own rollup edges were drawn at each
    metric's declared grain, so a summary at (origin, destination, date) never
    offers `flight_count` to a request at (origin, date) through them; only a
    per-request check sees that the dropped component is safe to sum away.
    The candidate binds them as non-stored columns; `_network_source` draws
    the same edges into the bridge graph so the emitter can attach them, and
    the scan / merge nodes apply the GROUP BY."""
    if not any(concept.is_aggregate for concept in terminals):
        return {}
    datasources = graph.scope.datasources
    target_grain = BuildGrain.from_concepts(terminals)
    # A filter FINER than the target grain splits the groups the roll would sum,
    # so the summary has to be filtered before it is aggregated. A binding says
    # only "this source can produce that address"; it cannot also say "and the
    # predicate must land on this scan", and the emitter routes the predicate on
    # its own -- to whichever source binds the filter column, which for a
    # property of another table's key is not this one. The roll then sums
    # unfiltered rows and joins them to a filtered fact scan, which both drops
    # the filter and fans the aggregate out. `_plan_finer_filter_rollup` is the
    # path that serves this shape safely, by PINNING one datasource that carries
    # the aggregate and the finer column together and pushing the filter into it.
    if any(
        filter_finer_row_args(clause, target_grain, environment.concepts)
        for clause in (conditions, deferred_conditions)
    ):
        return {}
    out: dict[str, list[BuildConcept]] = {}
    for node, datasource in graph.datasources.items():
        if not holds_every_kept_row(datasource, conditions):
            continue
        rolled = source_rollup_concepts(
            datasource=datasource,
            requested_concepts=terminals,
            concepts_by_address=environment.concepts,
            datasources=datasources,
            target_grain=target_grain,
            conditions=conditions,
            joined=True,
        )
        if rolled:
            out[node] = rolled
    return out


def owed_columns(
    datasource: BuildDatasource | BuildUnionDatasource, rolled: list[BuildConcept]
) -> dict[str, list[BuildConcept]]:
    """Each rolled `agg(x ? c)` -> the columns of `c` a lookup onto
    `datasource`'s rows must supply (`joined_condition_columns`)."""
    if not isinstance(datasource, BuildDatasource):
        return {}
    return {
        concept.address: columns
        for concept in rolled
        if (columns := joined_condition_columns(datasource, concept))
    }


def _probe_offers(
    graph: ReferenceGraph, emitted_by_node: dict[str, set[str]]
) -> dict[str, set[str]]:
    """Presence-probe address -> the datasource identifiers this GRAPH offers it
    off. Distinct from who may legitimately carry it: the graph's offer is what
    the search can actually select."""
    out: dict[str, set[str]] = {}
    for node, datasource in graph.datasources.items():
        if node not in emitted_by_node:
            continue
        for address in emitted_by_node[node]:
            if is_presence_probe(address):
                out.setdefault(address, set()).update(
                    datasource_identifiers(datasource)
                )
    return out


def _may_bind(
    datasource: BuildDatasource | BuildUnionDatasource,
    address: str,
    owners: dict[str, frozenset[str]],
) -> bool:
    pinned = owners.get(address)
    if pinned is None:
        return True
    if isinstance(datasource, BuildUnionDatasource):
        return any(child.identifier in pinned for child in datasource.children)
    return datasource.identifier in pinned


def _candidate(
    node: str,
    datasource: BuildDatasource | BuildUnionDatasource,
    emitted: set[str],
    stored: set[str],
    conditions: BuildWhereClause | None,
    equivalence: dict[str, str],
    environment: BuildEnvironment,
    promoted: frozenset[str] = frozenset(),
) -> SourceCandidate:
    """Label one scan. The only thing a caller decides is which addresses the
    scan emits and which of those are STORED columns rather than inline
    derivations; everything else follows from the datasource. `promoted`: `~`
    keys whose members this request need not complete (a region domain does,
    above it), so the fact's own column binds them as fully as the request
    needs. What the scan binds partially is `scan_partial_addresses`, the
    rule the scan node stamps by too."""
    partial = scan_partial_addresses(
        datasource,
        [c for c in (_concept(a, environment) for a in emitted) if c is not None],
        stored,
        exempt=promoted,
    )
    # Padding a value the scan computes for its own rows reads NULL on the rows
    # it lacks; a null-sensitive one (`rqty is not null`) holds a value there,
    # so it is computed after the join, from the padded inputs.
    emitted = {
        address
        for address in emitted
        if address not in partial
        or (concept := _concept(address, environment)) is None
        or concept.spellings & stored
        or not null_sensitive(concept)
    }
    return SourceCandidate(
        node=node,
        datasource=datasource,
        bindings=_bindings_for(emitted, partial, stored, equivalence),
        condition=_condition_fit(datasource, conditions, environment),
        is_union=isinstance(datasource, BuildUnionDatasource),
        grain=_grain_classes(datasource, equivalence),
    )


def _candidate_for(
    node: str,
    datasource: BuildDatasource | BuildUnionDatasource,
    node_emitted: set[str],
    conditions: BuildWhereClause | None,
    equivalence: dict[str, str],
    owners: dict[str, frozenset[str]],
    environment: BuildEnvironment,
    rolled: frozenset[str] = frozenset(),
    promoted: frozenset[str] = frozenset(),
) -> SourceCandidate | None:
    emitted = {
        address for address in node_emitted if _may_bind(datasource, address, owners)
    }
    if not emitted:
        return None
    # A rollup binding may share its address with a stored column (a named
    # metric's summary column), but at this request's grain it is a GROUP over
    # that column, not the column itself.
    return _candidate(
        node,
        datasource,
        emitted,
        stored={column.concept.address for column in datasource.columns} - rolled,
        conditions=conditions,
        equivalence=equivalence,
        environment=environment,
        promoted=promoted,
    )


def _grain_classes(
    datasource: BuildDatasource | BuildUnionDatasource, equivalence: dict[str, str]
) -> frozenset[str]:
    components = set(datasource.grain.components)
    if not components:
        # A datasource with no DECLARED grain still has a row identity when it
        # binds KEY concepts; infer it, so the directed lookup test
        # (`functional_into`) can judge chains INTO it instead of refusing.
        # Strictly more conservative than an empty grain, which the undirected
        # `joins_functionally` treats as trivially covered by ANY shared key.
        components = {
            column.concept.address
            for column in datasource.columns
            if column.concept.purpose == Purpose.KEY
        }
    return frozenset(equivalence.get(address, address) for address in components)


def _bindings_for(
    emitted: set[str],
    partial: set[str],
    stored: set[str],
    equivalence: dict[str, str],
) -> dict[str, Binding]:
    return {
        equivalence.get(address, address): Binding(
            address=address,
            strength=(
                BindingStrength.PARTIAL if address in partial else BindingStrength.FULL
            ),
            stored=address in stored,
        )
        for address in sorted(emitted)
    }


def _drop_dominated_arms(
    candidates: dict[str, SourceCandidate], requested: list[str]
) -> dict[str, SourceCandidate]:
    """Drop the partition arms (and the union assembled from them) that one
    COMPLETE scan makes redundant for this request.

    An arm is row-partial for its grain, so outside a WHERE that implies its
    predicate it can only ever serve as one piece of a whole-population read.
    A complete candidate (no partition predicate, no partial binding) at the
    SAME grain that binds every requested address the arm binds IS that
    whole-population read, and serves every obligation the arm or the union
    could. Deciding that here, once, is what keeps N partitions of a model
    from putting N^2 partner tests and 2^N cover states on a search whose
    answer is the complete scan. Only requested addresses are compared: an
    arm binds columns the rollup never carries, but a column nobody asked for
    cannot make the arm worth reading. IMPLIED_EXACT arms are untouched, as
    in `_subsumed_arms`: pre-filtered to the requested rows, they beat the
    whole read."""
    complete = [
        candidate
        for candidate in candidates.values()
        if isinstance(candidate.datasource, BuildDatasource)
        and candidate.datasource.non_partial_for is None
        and not any(binding.partial for binding in candidate.bindings.values())
    ]
    if not complete:
        return candidates
    asked = set(requested)
    out: dict[str, SourceCandidate] = {}
    for node, candidate in candidates.items():
        datasource = candidate.datasource
        is_arm = isinstance(datasource, BuildUnionDatasource) or (
            isinstance(datasource, BuildDatasource)
            and datasource.non_partial_for is not None
        )
        if not is_arm or candidate.condition is not ConditionFit.NEUTRAL:
            out[node] = candidate
            continue
        needed = asked & set(candidate.bindings)
        if any(
            other.grain == candidate.grain and needed <= set(other.bindings)
            for other in complete
        ):
            continue
        out[node] = candidate
    return out


def _subsumed_arms(candidates: dict[str, SourceCandidate]) -> dict[str, str]:
    """Arm node -> the union candidate whose children include it, for arms that
    are redundant wherever that union is also on offer.

    A union candidate is the same family of columns over the whole partition
    population; an arm is one partition and is row-partial for the family's
    grain. So anywhere an arm can serve (as a coverer, a labeling hop, a
    co-locator) the union serves at least as well, without carrying the arm's
    partiality into the cover.

    Excluded: an arm the request's WHERE implies exactly (`IMPLIED_EXACT`). The
    predicate has already narrowed the request to that arm's own rows, so the
    union is strictly worse there: it re-reads the partitions the filter
    removes. Matching on identifiers, not identity, because the union's children
    are the environment's datasources while the candidates are the graph's.

    An arm in two unions (its own family, and a cover mixing families on the
    discriminator) maps to the one sharing most of its columns: the prune
    fires only where that union is on offer, and the mixed cover never offers
    the family's own columns (TPC-DS q83's return date)."""
    by_identifier: dict[str, str] = {}
    for node, candidate in candidates.items():
        if isinstance(candidate.datasource, BuildDatasource):
            by_identifier[candidate.datasource.identifier] = node
    out: dict[str, str] = {}
    for node, candidate in candidates.items():
        datasource = candidate.datasource
        if not isinstance(datasource, BuildUnionDatasource):
            continue
        for child in datasource.children:
            arm = by_identifier.get(child.identifier)
            if arm is None or candidates[arm].condition.partial_is_full:
                continue
            prior = out.get(arm)
            if prior is None or _shared_bindings(
                candidates, arm, node
            ) > _shared_bindings(candidates, arm, prior):
                out[arm] = node
    return out


def _shared_bindings(
    candidates: dict[str, SourceCandidate], arm: str, union: str
) -> int:
    return len(candidates[arm].bindings.keys() & candidates[union].bindings.keys())


def terminal_addresses(terminals: list[BuildConcept]) -> list[str]:
    """Single-row / abstract-grain concepts join by cross product, never by a
    key, so they must not drive connectivity: sourcing them is a cross join the
    caller adds. The `__preql_internal` concepts are declared single-row, so
    this is also what keeps them out. A grand-total `agg(x ? c)` is sourced
    off a summary's rows, which a column of `c` may have to be joined onto
    (`ObligationKind.JOINED`), so it drives the search, and so does every
    rollable total read off the same rows beside it."""
    filtered = any(c.filtered_rollup is not None for c in terminals)
    return sorted(
        {
            concept.address
            for concept in terminals
            if concept.granularity != Granularity.SINGLE_ROW
            or (filtered and concept.rollup_signature is not None)
        }
    )


def _drop_scalar_bindings(
    candidates: dict[str, SourceCandidate],
    kept: set[str],
    environment: BuildEnvironment,
) -> dict[str, SourceCandidate]:
    """A single-row value is the same on every row, so two scans sharing it are
    paired by it on nothing: as a join key it only drops the rows of a scan
    that reaches its binder through a partial join (#1268). Unbound, it is
    never a join key; it is sourced apart and cross joined
    (`terminal_addresses`)."""
    out = dict(candidates)
    for node, candidate in candidates.items():
        dropped = {
            representative
            for representative, binding in candidate.bindings.items()
            if representative not in kept
            and (concept := _concept(binding.address, environment)) is not None
            and concept.granularity == Granularity.SINGLE_ROW
        }
        if dropped:
            bindings = {k: v for k, v in candidate.bindings.items() if k not in dropped}
            out[node] = replace(candidate, bindings=bindings)
    return out


def _concept(address: str, environment: BuildEnvironment) -> BuildConcept | None:
    return environment.concepts.get(address) or environment.canonical_concepts.get(
        address
    )


def absorbs_null(concept: BuildConcept | None) -> bool:
    """A BASIC row value that takes a value where its inputs are NULL: a
    COALESCE or a CASE with an ELSE in its lineage."""
    if concept is None or concept.derivation is not Derivation.BASIC:
        return False
    return _expr_absorbs_null(concept.lineage)


def _expr_absorbs_null(expr: object) -> bool:
    if isinstance(expr, BuildConcept):
        return absorbs_null(expr)
    if isinstance(expr, BuildParenthetical):
        return _expr_absorbs_null(expr.content)
    if not isinstance(expr, BuildFunction):
        return False
    if expr.operator == FunctionType.COALESCE or (
        expr.operator == FunctionType.CASE
        and any(isinstance(arg, BuildCaseElse) for arg in expr.arguments)
    ):
        return True
    return any(_expr_absorbs_null(arg) for arg in expr.arguments)


# skip NULL arguments rather than propagate them
_NULL_SKIPPING_FUNCTIONS = frozenset(
    {
        FunctionType.COALESCE,
        FunctionType.CONCAT,
        FunctionType.CONCAT_WS,
        FunctionType.GREATEST,
        FunctionType.LEAST,
    }
)


def null_sensitive(concept: BuildConcept | None) -> bool:
    """A row value that is not NULL where its inputs are (`coalesce(x, 0)`, `x
    is null`, `concat`, a CASE with an ELSE), or an aggregate over one: under a
    `union join` it is evaluated on the padded rows, not padded after."""
    if concept is None:
        return False
    if concept.derivation is Derivation.AGGREGATE and isinstance(
        concept.lineage, BuildAggregateWrapper
    ):
        return any(_expr_null_sensitive(a) for a in concept.lineage.function.arguments)
    if concept.derivation is not Derivation.BASIC:
        return False
    return _expr_null_sensitive(concept.lineage)


def _expr_null_sensitive(expr: object) -> bool:
    if isinstance(expr, BuildConcept):
        return expr.derivation is Derivation.BASIC and null_sensitive(expr)
    if isinstance(expr, BuildParenthetical):
        return _expr_null_sensitive(expr.content)
    if isinstance(expr, BuildComparison):
        # membership matches by identity, so it is never NULL
        if expr.operator in (
            ComparisonOperator.IS,
            ComparisonOperator.IS_NOT,
            ComparisonOperator.IN,
            ComparisonOperator.NOT_IN,
        ):
            return True
        return _expr_null_sensitive(expr.left) or _expr_null_sensitive(expr.right)
    if isinstance(expr, BuildConditional):
        return _expr_null_sensitive(expr.left) or _expr_null_sensitive(expr.right)
    if isinstance(expr, BuildCaseWhen):
        return _expr_null_sensitive(expr.comparison) or _expr_null_sensitive(expr.expr)
    if isinstance(expr, BuildCaseSimpleWhen):
        return _expr_null_sensitive(expr.value_expr) or _expr_null_sensitive(expr.expr)
    if not isinstance(expr, BuildFunction):
        return False
    if expr.operator in _NULL_SKIPPING_FUNCTIONS or (
        expr.operator in (FunctionType.CASE, FunctionType.SIMPLE_CASE)
        and any(isinstance(arg, BuildCaseElse) for arg in expr.arguments)
    ):
        return True
    return any(_expr_null_sensitive(arg) for arg in expr.arguments)


def _decomposable(
    address: str,
    environment: BuildEnvironment,
    sourced: set[str],
    equivalence: dict[str, str],
    seen: frozenset[str] = frozenset(),
) -> bool:
    """No source emits this address, but if it is an expression over terminals
    the search is ALREADY sourcing, it is computed inline once they are joined,
    so it is not itself a sourcing requirement. The parents must be requested,
    not merely bindable: dropping a derived terminal whose parent nothing asks
    for would lose the requirement instead of relocating it. Only BASIC lineage
    qualifies; an aggregate, a window, a filter or a rowset output is its own
    opaque unit and anchors a join."""
    if address in sourced:
        return True
    if address in seen:
        return False
    if is_presence_probe(address):
        # A presence probe is a deliberately opaque single-arg COALESCE over a
        # coalescing key-group member, and build-time canonical substitution
        # rewrites that argument to the group canonical, which EVERY member's
        # datasource binds identically. So its lineage always looks decomposable
        # and inlining it computes "did this side match?" off whichever source
        # won, which is the exact collapse the probe exists to prevent. It is
        # pinned to its own side by `_datasource_renders_probe`.
        return False
    concept = _concept(address, environment)
    if concept is None or concept.derivation is not Derivation.BASIC:
        return False
    lineage = concept.lineage
    if lineage is None:
        return False
    arguments = [
        equivalence.get(c.address, c.address) for c in lineage.concept_arguments
    ]
    return bool(arguments) and all(
        _decomposable(argument, environment, sourced, equivalence, seen | {address})
        for argument in arguments
    )


def connector_join_keys(alias: str, origin: BuildConcept) -> set[str]:
    """The join axis a derived connector must advertise on top of its grain.

    A connector exists to RELATE two sides, so it has to offer an address other
    than the merged key it provides. Nearly every non-BASIC derivation already
    does (an aggregate's grain is its `by`, a window's is its partition) and
    for those this is empty. The row-multiplying family is the exception: parse
    deliberately gives `unnest`/`date_spine` no grain at all (row identity is
    the input's grain times the element, which no Grain can spell), so the
    concept falls back to self-grain and the merge then rewrites that onto the
    merged class. Such a grain says only "I am the merged key": the two sides
    share no binding, the cover disconnects, and the plan degrades to a cross
    join.

    `keys` is where parse put the input axis, and it survives the canonical
    rewrite the grain did not. Empty for a keyless spine (`unnest([1,2,3])`),
    which has no axis to offer and needs none."""
    provided = {alias} | origin.all_spellings
    if set(origin.grain.components) - provided:
        return set()
    return parent_axis_keys(origin.keys or ()) - provided


def _connector_candidates(
    environment: BuildEnvironment, equivalence: dict[str, str], emitted: set[str]
) -> dict[str, SourceCandidate]:
    """A candidate per derived connector: a merge key whose real lineage is a
    non-BASIC (recursive / aggregate / window) origin in `alias_origin_lookup`,
    while `environment.concepts` holds a demoted lineage-less twin.

    No scan emits such a key (only BASIC lineage computes inline), so on
    datasource/concept bindings alone the two sides it relates share no
    binding and the cover disconnects. The connector's subplan is real, though:
    `_derived_connector_nodes` materializes the origin carrying the merged key
    AND its own grain keys, and joins on them. This candidate binds exactly
    that contract (the key's equivalence class plus the origin's grain keys),
    so the `connected` obligation can select the connector instead of giving
    up, and the emitter already knows how to render the choice."""
    out: dict[str, SourceCandidate] = {}
    for alias, origin in sorted(environment.alias_origin_lookup.items()):
        if origin.lineage is None or inline_scalar(origin):
            continue
        if not origin_inputs_sourceable(origin, emitted):
            continue
        # A merge origin whose relation a complete table already stores
        # (`merge (max(raw) by cluster_id) into species` beside a `(tree_id,
        # species)` table) relates nothing a scan cannot; as a candidate it
        # reads no relation of its own, so the search would re-derive the key
        # through it instead of reading the stored column.
        canonical = environment.concepts.get(alias)
        if (
            canonical is not None
            and canonical.address != alias
            and origin_relation_stored(origin, canonical, environment)
        ):
            continue
        provided = {alias} | origin.spellings
        input_keys = connector_join_keys(alias, origin)
        grain = frozenset(
            equivalence.get(component, component)
            for component in (*origin.grain.components, *input_keys)
        )
        bindings: dict[str, Binding] = {}
        for address in sorted(provided | set(origin.grain.components) | input_keys):
            bindings[equivalence.get(address, address)] = Binding(
                address=alias if address in provided else address,
                strength=BindingStrength.FULL,
                stored=False,
                injected=True,
            )
        if not bindings:
            continue
        node = f"{CONNECTOR_NODE_PREFIX}{alias}"
        out[node] = SourceCandidate(
            node=node,
            datasource=None,
            bindings=bindings,
            condition=ConditionFit.NEUTRAL,
            is_union=False,
            grain=grain,
        )
    return out


def _join_requirements(
    terminals: list[BuildConcept],
    environment: BuildEnvironment,
    equivalence: dict[str, str],
) -> tuple[JoinRequirement, ...]:
    """The declared relations this request actually traverses, in the search's
    address space. Same source of truth as `inject_authored_join_key_terminals`,
    so the two agree on which relations need discovery help at all."""
    out: list[JoinRequirement] = []
    for pair in relevant_authored_join_pairs(terminals, environment):
        canonical = equivalence.get(pair.canonical.address, pair.canonical.address)
        keys = []
        for member in (pair.left, pair.right):
            resolved = set()
            for address in member.keys or ():
                key = environment.concepts.get(address)
                own = key.address if key is not None else address
                resolved.add(equivalence.get(own, own))
            keys.append(frozenset(resolved))
        out.append(
            JoinRequirement(canonical=canonical, left_keys=keys[0], right_keys=keys[1])
        )
    return tuple(out)


def _address_grains(
    environment: BuildEnvironment,
    addresses: set[str],
    equivalence: dict[str, str],
) -> dict[str, frozenset[str]]:
    out: dict[str, frozenset[str]] = {}
    for address in addresses:
        concept = environment.concepts.get(address)
        if concept is None:
            continue
        out[equivalence.get(address, address)] = frozenset(
            equivalence.get(component, component)
            for component in concept.grain.components
        )
    return out


def _relevant_nodes(
    graph: ReferenceGraph,
    emitted_by_node: dict[str, set[str]],
    addresses: list[str],
    environment: BuildEnvironment,
    equivalence: dict[str, str],
    extra_sets: list[frozenset[str]],
) -> set[str]:
    """Datasource nodes some cover could contain: the join-components of the
    pool touching a requested address, over CANONICAL emitted addresses.
    Computed before labeling, because a candidate's binding keys are exactly
    its canonicalized emitted addresses (minus probe-ownership removals), so
    address-reachability over this bipartite graph over-approximates every
    join any cover could make. `extra_sets` carries the connector candidates'
    binding keys, since a derived connector can bridge scans that share no
    address. Presence-probe carriers are seeded by node: their binding
    is INJECTED by `pin_unoffered_probes`, never emitted by the graph."""
    canonical: dict[str, set[str]] = {
        node: {equivalence.get(a, a) for a in emitted}
        for node, emitted in emitted_by_node.items()
    }
    address_nodes: dict[str, set[str]] = {}
    for node, canon in canonical.items():
        for address in canon:
            address_nodes.setdefault(address, set()).add(node)
    carrier_ids: set[str] = set()
    for address in addresses:
        if not is_presence_probe(address):
            continue
        member = probe_member_address(address, environment)
        if member is None:
            continue
        carrier_ids.update(
            c.identifier
            for c in member_binding_datasources(member, graph.scope.datasources)
        )
    stack: list[str] = [
        node
        for node, datasource in graph.datasources.items()
        if node in canonical
        and carrier_ids.intersection(datasource_identifiers(datasource))
    ]
    # bridge sets are join EDGES, not selectable nodes: reaching any address of
    # one reaches them all
    bridges = [set(extra) for extra in extra_sets]
    seen_addresses: set[str] = set()
    frontier = {equivalence.get(a, a) for a in addresses}
    included: set[str] = set()
    while stack or frontier:
        while frontier:
            address = frontier.pop()
            if address in seen_addresses:
                continue
            seen_addresses.add(address)
            stack.extend(address_nodes.get(address, ()))
            for bridge in bridges:
                if address in bridge:
                    frontier |= bridge - seen_addresses
        while stack:
            node = stack.pop()
            if node in included:
                continue
            included.add(node)
            frontier |= canonical[node] - seen_addresses
            if frontier:
                break
    return included


def _searched_terminals(
    requested: list[str],
    candidates: dict[str, SourceCandidate],
    environment: BuildEnvironment,
    equivalence: dict[str, str],
) -> list[str]:
    bound = {address for c in candidates.values() for address in c.bindings}
    full = {
        address
        for c in candidates.values()
        for address, binding in c.bindings.items()
        if binding.strength is BindingStrength.FULL
    }
    sourced = {address for address in requested if address in bound}
    # a NULL-absorbing derivation a scan computes over only part of the rows
    # is wrong on the rest (`coalesce(ret, 0)` is NULL there, not 0): it is
    # computed over the joined rows instead, from its inputs
    return [
        address
        for address in requested
        if (
            address in sourced
            and (address in full or not absorbs_null(_concept(address, environment)))
        )
        or not _decomposable(address, environment, sourced - {address}, equivalence)
    ]


@dataclass(frozen=True)
class _NetworkInputs:
    """What every candidate of one request is labeled against: the requested
    addresses, each node's emitted set and rollups, the columns a rolled
    binding owes, the equivalence classes and the probe owners."""

    addresses: list[str]
    all_addresses: set[str]
    rollups: dict[str, list[BuildConcept]]
    owed_by_node: dict[str, dict[str, list[BuildConcept]]]
    owed_addresses: set[str]
    emitted_by_node: dict[str, set[str]]
    equivalence: dict[str, str]
    owners: dict[str, frozenset[str]]


def _emitted_by_node(
    graph: ReferenceGraph, rollups: dict[str, list[BuildConcept]]
) -> dict[str, set[str]]:
    # The one place a node's emitted set is derived; `_probe_offers` and
    # `_candidate_for` read it rather than re-walking the graph's neighbors
    # (three walks per node otherwise, and the graph does not change here).
    return {
        node: _emitted_addresses(graph, node)
        | {concept.address for concept in rollups.get(node, [])}
        for node in graph.datasources
        if node in graph
    }


def _network_inputs(
    terminals: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    conditions: BuildWhereClause | None,
    deferred_conditions: BuildWhereClause | None,
) -> _NetworkInputs:
    addresses = terminal_addresses(terminals)
    all_addresses = set(addresses)
    rollups = rollup_concepts_by_node(
        terminals, environment, graph, conditions, deferred_conditions
    )
    owed_by_node = {
        node: owed
        for node, rolled in rollups.items()
        if (owed := owed_columns(graph.datasources[node], rolled))
    }
    owed_addresses = {
        c.address for owed in owed_by_node.values() for cs in owed.values() for c in cs
    }
    all_addresses |= owed_addresses
    emitted_by_node = _emitted_by_node(graph, rollups)
    for node_emitted in emitted_by_node.values():
        all_addresses |= node_emitted
    equivalence = environment.address_roots(all_addresses, spellings=True)
    owners = probe_owners(
        environment,
        graph.scope.datasources,
        all_addresses,
        _probe_offers(graph, emitted_by_node),
        {
            identifier
            for node, datasource in graph.datasources.items()
            if node in graph
            for identifier in datasource_identifiers(datasource)
        },
    )
    return _NetworkInputs(
        addresses=addresses,
        all_addresses=all_addresses,
        rollups=rollups,
        owed_by_node=owed_by_node,
        owed_addresses=owed_addresses,
        emitted_by_node=emitted_by_node,
        equivalence=equivalence,
        owners=owners,
    )


def _with_owes(
    candidate: SourceCandidate,
    owed: dict[str, list[BuildConcept]],
    equivalence: dict[str, str],
) -> SourceCandidate:
    return replace(
        candidate,
        owes={
            equivalence.get(address, address): frozenset(
                equivalence.get(c.address, c.address) for c in columns
            )
            for address, columns in owed.items()
        },
    )


def _scan_candidates(
    inputs: _NetworkInputs,
    graph: ReferenceGraph,
    relevant: set[str],
    conditions: BuildWhereClause | None,
    environment: BuildEnvironment,
) -> dict[str, SourceCandidate]:
    candidates: dict[str, SourceCandidate] = {}
    for node, datasource in sorted(graph.datasources.items()):
        if node not in relevant:
            continue
        candidate = _candidate_for(
            node,
            datasource,
            inputs.emitted_by_node[node],
            conditions,
            inputs.equivalence,
            inputs.owners,
            environment,
            frozenset(concept.address for concept in inputs.rollups.get(node, [])),
            # the spans this group does not extend: another group completes
            # them, or nothing demands their regions, so the fact's `~` column
            # is a full binding here
            promoted=environment.span_scope.declined,
        )
        if candidate is not None and node in inputs.owed_by_node:
            candidate = _with_owes(
                candidate, inputs.owed_by_node[node], inputs.equivalence
            )
        if candidate is not None and not candidate.condition.disqualifying:
            candidates[node] = candidate
    return candidates


def _network_candidates(
    inputs: _NetworkInputs,
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    conditions: BuildWhereClause | None,
    requested: list[str],
) -> dict[str, SourceCandidate]:
    """Every relevant scan and derived connector, before the axis passes."""
    emitted = set().union(*inputs.emitted_by_node.values())
    connector_candidates = _connector_candidates(
        environment, inputs.equivalence, emitted
    )
    relevant = _relevant_nodes(
        graph,
        inputs.emitted_by_node,
        inputs.addresses + sorted(inputs.owed_addresses),
        environment,
        inputs.equivalence,
        [frozenset(candidate.bindings) for candidate in connector_candidates.values()],
    )
    candidates = _scan_candidates(inputs, graph, relevant, conditions, environment)
    for node, connector in connector_candidates.items():
        candidates.setdefault(node, connector)
    candidates = _drop_dominated_arms(candidates, requested)
    return pin_unoffered_probes(
        inputs.addresses,
        candidates,
        environment,
        graph.scope.datasources,
        inputs.equivalence,
    )


def _unbind_axis_scalars(
    candidates: dict[str, SourceCandidate],
    searched: list[str],
    requested: list[str],
    environment: BuildEnvironment,
    equivalence: dict[str, str],
) -> tuple[dict[str, SourceCandidate], list[str]]:
    unbound = drop_axis_scalar_bindings(
        set(requested_axis_groups(searched, environment, equivalence))
        | {
            equivalence.get(group, group)
            for group in environment.scoped_join_key_groups
            if is_join_key_group(group, environment)
        },
        candidates,
        environment,
        equivalence,
    )
    if unbound == candidates:
        return candidates, searched
    return unbound, _searched_terminals(requested, unbound, environment, equivalence)


def build_source_network(
    terminals: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    conditions: BuildWhereClause | None = None,
    deferred_conditions: BuildWhereClause | None = None,
    arm_local: bool = False,
) -> SourceNetwork:
    inputs = _network_inputs(
        terminals, environment, graph, conditions, deferred_conditions
    )
    equivalence = inputs.equivalence
    requested = [equivalence.get(a, a) for a in inputs.addresses]
    candidates = _network_candidates(inputs, environment, graph, conditions, requested)
    searched = _searched_terminals(requested, candidates, environment, equivalence)
    address_grain = _address_grains(environment, inputs.all_addresses, equivalence)
    families = axis_families(
        searched,
        candidates,
        environment,
        graph.scope.datasources,
        equivalence,
        address_grain,
        conditions,
        arm_local,
    )
    candidates, searched = _unbind_axis_scalars(
        candidates, searched, requested, environment, equivalence
    )
    candidates = downgrade_axis_bindings(families, candidates)
    candidates = _drop_scalar_bindings(
        candidates,
        set(searched) | {equivalence.get(a, a) for a in inputs.owed_addresses},
        environment,
    )
    return SourceNetwork(
        terminals=tuple(searched),
        candidates=candidates,
        equivalence=equivalence,
        address_grain=address_grain,
        join_requirements=_join_requirements(terminals, environment, equivalence),
        axis_families=families,
        subsumed_arms=_subsumed_arms(candidates),
    )
