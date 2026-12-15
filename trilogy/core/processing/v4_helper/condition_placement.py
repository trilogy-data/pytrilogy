"""Condition placement for the v4 group graph.

The planner is intentionally side-effect free: it inspects the group graph and
returns the groups that should receive each decomposed WHERE atom. The caller is
responsible for mutating ``GroupAttrs.condition_atoms``.
"""

from collections.abc import Collection, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    Derivation,
    Granularity,
)
from trilogy.core.exceptions import (
    DisconnectedConceptsException,
    UnresolvableQueryException,
)
from trilogy.core.models.build import (
    BoolExpr,
    BuildAggregateWrapper,
    BuildConcept,
    BuildFilterItem,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
    BuildWhereClause,
)
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.condition_utility import (
    args_holding_on_absent,
    decompose_condition,
    holds_on_absent_group,
    membership_set_addresses,
    padding_disjuncts,
)
from trilogy.core.processing.discovery_utility import (
    _output_is_rootless,
    _scalar_rooted,
)
from trilogy.core.processing.functional_dependency import (
    build_fd_determines_all,
    strict_fd_closure,
    strict_fd_determines_all,
)
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
)

from .concept_graph import computed_origin_relation_members
from .constants import (
    FINAL_NODE_ID,
    GROUPING_DERIVATIONS,
    IN_SET_PLAN,
    NESTED_DEPTHS,
    DepthLabel,
    EdgeKind,
)
from .edges import (
    EdgeMap,
    edge_kind,
    edges_of_kind,
    feeds_only_sets,
    lineage_subgraph,
    subgraph_of_kinds,
)
from .joined_rows import joined_rows_group
from .keyspace import lineage_reads
from .models import (
    ConceptAttrs,
    ConceptSets,
    GroupAttrs,
    GroupBucket,
    JoinedRows,
    RootReason,
    pairing_keys,
)
from .projection import decided_at_output_grain, iter_row_lineage, literal_producible
from .region_reads import restated_over_region
from .staged_where import (
    CROSS_ROW_DERIVATIONS,
    concept_is_cross_row,
    stage_computes_cross_row,
    stage_lineage_addresses,
)

_EMITS_GROUP_BY: set[Derivation] = {
    Derivation.AGGREGATE,
    Derivation.GROUP_TO,
}


class PlacementReason(Enum):
    UPSTREAM_MOST = "upstream_most"
    FINAL_RECONVERGENCE = "final_reconvergence"
    FINAL_CROSS_GRAIN_AGGREGATE = "final_cross_grain_aggregate"
    DISCONNECTED_GATE = "disconnected_gate"
    FINAL_UNCOVERED_CONTRIBUTOR = "final_uncovered_contributor"
    CONJUNCTION_RECOMPUTE = "conjunction_recompute"
    # A row atom copied onto a select-phase aggregate that the elected host
    # does not feed, so both siblings aggregate the same filtered population.
    UNCOVERED_GROUPING_HOST = "uncovered_grouping_host"
    # An earlier `then where` stage's row atom delivered as an input filter on
    # a later stage's cross-row computation (its d1 feeder scan or host).
    STAGE_PRECONDITION = "stage_precondition"
    # A row atom over something absent on a region that has a domain,
    # restated at FINAL where the domain's rows join back.
    FINAL_SPAN_DOMAIN = "final_span_domain"
    # A row atom keyed on a pinned value's anchors, restricting the scan the
    # pin is evaluated over to the select's rows.
    PIN_INPUT = "pin_input"
    # A WHERE over a scoped rowset join, applied once on the joined rows that
    # every aggregate over them and FINAL read (`joined_rows`).
    JOINED_ROWS = "joined_rows"


@dataclass(frozen=True)
class ConditionPlacement:
    atom: BoolExpr
    group_ids: tuple[str, ...]
    reason: PlacementReason


def _at_final(atom: BoolExpr, reason: PlacementReason) -> ConditionPlacement:
    return ConditionPlacement(atom=atom, group_ids=(FINAL_NODE_ID,), reason=reason)


def _emits_group_by(gid: str, buckets: dict[str, GroupBucket]) -> bool:
    return gid in buckets and buckets[gid].derivation in _EMITS_GROUP_BY


def _reads_post_merge_axis(
    row_inputs: set[str], scoped_join_member_addresses: frozenset[str]
) -> bool:
    """A presence probe or scoped-join member reads the coalesced axis, which
    only exists above the completion merge."""
    return any(
        is_presence_probe(addr) or addr in scoped_join_member_addresses
        for addr in row_inputs
    )


def main_lineage_groups(
    lineage_only: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    mandatory_list: list[BuildConcept],
) -> set[str]:
    """Groups in the user-facing pipeline.

    These are the groups whose primary members produce a mandatory concept,
    plus all their lineage-edge ancestors. Used to bias condition placement
    away from existence-only side channels. A merged key is produced under its
    origin's name (`merge m into label` computes `label` as `m`).
    """
    mandatory_addrs = {a for c in mandatory_list for a in (c.address, *c.pseudonyms)}
    seeds = {
        gid for gid, b in buckets.items() if mandatory_addrs & set(b.primary_members)
    }
    if not seeds:
        return set(buckets.keys())
    main: set[str] = set(seeds)
    for seed in seeds:
        main |= nx.ancestors(lineage_only, seed)
    return main


def _reachable_input(
    gid: str,
    lineage_ancestors_graph: nx.DiGraph,
    host_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    group_members: dict[str, set[str]],
) -> set[str]:
    # A group hosts an atom over its OWN outputs only when it decides them per
    # row: a ROOT scan, or a UNION, whose stacked columns each arm renders from
    # its own contributing column (`gen_union` applies the atom in every arm).
    own = (
        set(group_members.get(gid, set()))
        if buckets.get(gid)
        and buckets[gid].derivation in (Derivation.ROOT, Derivation.UNION)
        else set()
    )
    # A ROOT joins its constraint feeders' values onto its rows, but passes
    # none of them on: a group reading the ROOT reaches them only through
    # its other parents (`max(x) by species` beside `min(x) by city, species`).
    root = buckets.get(gid) is not None and buckets[gid].derivation == Derivation.ROOT
    ancestors = nx.ancestors(lineage_ancestors_graph if root else host_graph, gid)
    if not ancestors:
        return own | set(group_members.get(gid, set()))
    reachable: set[str] = set(own)
    for anc in ancestors:
        reachable |= group_members.get(anc, set())
    return reachable


def _merged_elements(
    bucket: GroupBucket, concept_attrs: dict[str, ConceptAttrs] | None
) -> set[str]:
    """The key an unnested element is merged into: the expansion emits it
    under that spelling too (`merge tree_eco_region into ecoregion_id`)."""
    if bucket.derivation != Derivation.UNNEST or not concept_attrs:
        return set()
    pseudonyms = {
        p
        for ca in concept_attrs.values()
        if ca.address in bucket.primary_members
        for p in ca.pseudonyms
    }
    return set(bucket.grain_components) & pseudonyms


def _candidate_groups(
    atom: BoolExpr, row_inputs: set[str], scope: "_PlacementScope"
) -> list[str]:
    buckets = scope.buckets
    group_members = scope.group_members
    # No group feeding a RECURSIVE group hosts a row atom: filtering the edge
    # set changes reachability (the walk seeds from and steps through the same
    # rows). The recursion itself applies the atom to its finished walk.
    recursion_inputs = {
        anc
        for gid, bucket in buckets.items()
        if bucket.derivation == Derivation.RECURSIVE
        for anc in nx.ancestors(scope.lineage_ancestors_graph, gid)
    }
    candidates = [
        gid
        for gid in group_members
        if gid not in scope.d1_root_ids
        and gid not in recursion_inputs
        and row_inputs <= scope.reachable_input(gid)
    ]
    if not candidates:
        # No single group (with its ancestors) covers every input, but each
        # input may still be produced by SOME group (a rowset output compared
        # against a bare aggregate co-grained over that same rowset): the
        # branches only reconverge at FINAL, so return empty and let the
        # caller route the atom there. Raise only for an input no group
        # produces at all; that predicate would otherwise be silently dropped.
        produced = set().union(*group_members.values()) if group_members else set()
        missing = row_inputs - produced
        if missing:
            raise ValueError(
                f"Could not place condition atom {atom}: row inputs "
                f"{sorted(missing)} not produced by any group."
            )
        return []
    hosts: list[str] = []
    for gid in candidates:
        bucket = buckets.get(gid)
        if bucket is None:
            hosts.append(gid)
            continue
        if bucket.derivation == Derivation.UNNEST:
            continue
        # A WINDOW group can host an atom as a pre-window input filter (the
        # strategy builder peels it into a wrapper below the window), but an
        # atom over the window's OWN output has no pre-window rendering.
        if bucket.derivation == Derivation.WINDOW and (
            row_inputs & set(bucket.primary_members)
        ):
            continue
        hosts.append(gid)
    # A constant has no rows of its own to filter: hosting the atom, it
    # would read the atom's inputs off its parents, past any aggregate
    # between them and the rows (`height` under `sum(height) by city`).
    rowed = [
        gid
        for gid in hosts
        if gid not in buckets or buckets[gid].derivation != Derivation.CONSTANT
    ]
    return rowed or hosts


def _entity_peels_beside_row_stream(
    candidates: list[str],
    buckets: dict[str, GroupBucket],
    group_members: dict[str, set[str]],
    main_lineage: set[str],
    row_inputs: set[str],
    environment: BuildEnvironment,
) -> list[str]:
    """Entity peels that can host a row atom held only by a row stream FINAL
    never merges, and aggregate peels the atom is a function of beside one
    it does. The stream carries no output, so an atom elected onto it
    alone is dropped; a peel re-plans its rows from the datasources and,
    joined through the stream's copy of its key, keeps only the entities with
    a qualifying row."""
    streams = [
        gid
        for gid in candidates
        if gid in buckets and buckets[gid].reason is RootReason.ROW_STREAM
    ]
    if not streams:
        return []
    merged = any(gid in main_lineage for gid in streams)
    return [
        gid
        for gid in sorted(main_lineage)
        if gid not in candidates
        and gid in buckets
        and buckets[gid].anchor_keys
        and any(buckets[gid].anchor_keys <= group_members[s] for s in streams)
        and (not merged or _aggregate_peel_of(gid, buckets, row_inputs, environment))
    ]


def _aggregate_peel_of(
    gid: str,
    buckets: dict[str, GroupBucket],
    row_inputs: set[str],
    environment: BuildEnvironment,
) -> bool:
    """A peel of aggregates holds one row per group of the rows it summarizes,
    so it hosts its keys as the stream does and is joined preserved: when its
    keys determine the atom, it applies the atom itself
    (`SelectGrain.unfiltered_peel_keeps_rejected`). A peel of plain columns is
    a lookup the stream's rows gate."""
    bucket = buckets[gid]
    return any(
        (c := environment.concepts.get(a)) is not None
        and c.derivation == Derivation.AGGREGATE
        for a in bucket.primary_members
    ) and strict_fd_determines_all(environment, bucket.anchor_keys, row_inputs)


def _nested_scope_chain(
    gid: str, candidates: list[str], scope: "_PlacementScope"
) -> list[str]:
    """The nested groups on `gid`'s own lineage chain: the ones that feed it or
    carry its value out.

    NOT the connected component of the nested subgraph: sibling scopes share the
    ROOT_D1 feeder (two `by` gates over one fact both hang off `grp:root:root_d1`),
    so a component would fuse independent scopes and let one scope's grain answer
    for another's."""
    reachable = nx.ancestors(scope.lineage_ancestors_graph, gid) | nx.descendants(
        scope.lineage_ancestors_graph, gid
    )
    return [gid] + [
        c for c in candidates if c != gid and c in scope.nested_ids and c in reachable
    ]


def _nested_scope_swallows_atom(
    row_inputs: set[str],
    chosen_groups: tuple[str, ...],
    candidates: list[str],
    scope: "_PlacementScope",
) -> bool:
    """SOME elected host is a d1 scope that cannot pass the atom on.

    A d1 scope is reached through the WHERE, so its groups sit lineage-UPSTREAM
    of the statement's own rows and `_upstream_most` elects them over a ROOT
    that could host the atom just as well. Filtering inside the scope restricts
    that scope's VALUE, not the output population: harmless exactly when the
    scope's value re-enters the outer plan keyed BY the atom's own concepts, and
    a silent drop when it does not, because the scope's value is read back
    through a join on its GRAIN. An atom within that grain selects which groups
    survive and propagates outward; an atom over anything else only shifts each
    group's value, which is both invisible to the outer rows AND the population
    narrowing the flat-WHERE dual-scope split forbids (conjuncts must not filter
    each other). Grain exposure is asked of the host's whole nested CHAIN, not
    the host alone: the scope's aggregate is what carries the value out, and
    the filter feeding it sits at a finer grain of its own.

    Only once EVERY elected host is nested. A nested host elected ALONGSIDE an
    outer one already reaches the outer rows through that outer copy, and
    pulling the scope out from under it would re-run `_upstream_most` over a
    different pool and elect a different group entirely.

    But then SOME, not ALL: sibling scopes share one materialized ROOT_D1
    feeder, so an atom hosted on any one of them is pushed into that feeder and
    narrows every sibling's population too, even when that one scope keys its
    value by the atom's concept and could carry it. One swallower disqualifies
    the whole nested pool."""
    if not chosen_groups or not all(gid in scope.nested_ids for gid in chosen_groups):
        return False
    return any(
        not any(
            row_inputs <= set(scope.buckets[member].grain_components)
            for member in _nested_scope_chain(gid, candidates, scope)
            if member in scope.buckets
        )
        for gid in chosen_groups
    )


def _producer_closures(
    row_inputs: set[str],
    group_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    group_outputs: dict[str, set[str]],
) -> list[set[str]]:
    closures: list[set[str]] = []
    for addr in row_inputs:
        producers = [
            gid
            for gid, b in buckets.items()
            if b.depth_label == DepthLabel.D0 and addr in group_outputs[gid]
        ]
        if not producers:
            continue
        reach: set[str] = set(producers)
        for producer in producers:
            reach |= nx.descendants(group_graph, producer)
        closures.append(reach)
    return closures


def _producer_groups(
    row_inputs: set[str],
    buckets: dict[str, GroupBucket],
    group_outputs: dict[str, set[str]],
) -> set[str]:
    producer_groups: set[str] = set()
    for addr in row_inputs:
        producers = [gid for gid in buckets if addr in group_outputs[gid]]
        main_producers = [
            gid for gid in producers if buckets[gid].depth_label not in NESTED_DEPTHS
        ]
        producer_groups.update(main_producers or producers)
    return producer_groups


def _aggregate_outputs(
    row_inputs: set[str],
    buckets: dict[str, GroupBucket],
) -> set[str]:
    return {
        addr
        for addr in row_inputs
        if any(
            b.derivation in _EMITS_GROUP_BY and addr in set(b.primary_members)
            for b in buckets.values()
        )
    }


def _is_global(bucket: GroupBucket) -> bool:
    return set(bucket.grain_components) <= {ALL_ROWS_ADDRESS}


def _post_aggregation_producers(
    row_inputs: set[str], buckets: dict[str, GroupBucket], lineage_only: nx.DiGraph
) -> set[str]:
    """Producer groups of row inputs that are GLOBAL post-aggregation VALUES:
    a `by *` aggregate output (grain = the abstract all_rows marker, or no
    grain at all), or a derived concept (e.g. a bool BASIC wrapping one) whose
    producer sits lineage-downstream of such an aggregate. An atom referencing
    a global value is a 0/1-row gate: it may only be hosted at the value's
    producer (HAVING) or downstream of it; an upstream scan carrying the
    address as a computable member re-renders the aggregate inline at the
    HOSTING group's grain, silently turning the global gate into a per-grain
    HAVING. Deliberately untouched: a GRAINED aggregate value (its keyed
    consumers are legitimate join hosts; `web_total > store_total` joins both
    aggregate CTEs on the shared grain) and a MIXED atom pairing a global
    value with row-level inputs (`account_balance > avg_bal by *`, where the
    host is the row group with the global CTE cross-joined in, so pinning to
    the producer chain strands the row side). Pin only when EVERY row input is
    a global post-aggregation value."""
    producers: set[str] = set()
    for addr in row_inputs:
        producer: str | None = None
        for gid, b in buckets.items():
            if addr not in set(b.primary_members):
                continue
            if _is_global(b) and (
                b.derivation in _EMITS_GROUP_BY
                or (
                    gid in lineage_only
                    and any(
                        _emits_group_by(anc, buckets) and _is_global(buckets[anc])
                        for anc in nx.ancestors(lineage_only, gid)
                    )
                )
            ):
                producer = gid
            break
        if producer is None:
            return set()
        producers.add(producer)
    return producers


def _routes_to_final_for_cross_grain_aggregates(
    agg_outputs: set[str],
    buckets: dict[str, GroupBucket],
) -> bool:
    if not agg_outputs:
        return False
    agg_grains = {
        frozenset(b.grain_components)
        for b in buckets.values()
        if b.derivation in _EMITS_GROUP_BY and set(b.primary_members) & agg_outputs
    }
    return len(agg_grains) > 1


def _host_election_graph(
    lineage_ancestors_graph: nx.DiGraph,
    group_edges: EdgeMap,
    buckets: dict[str, GroupBucket],
) -> nx.DiGraph:
    """The ancestry an atom's host is elected over. A ROOT re-plans its rows
    from the datasources and never reads a constraint feeder's node, so the
    feeder is not upstream of it: an atom elected onto the feeder in its place
    is never applied."""
    host_graph = lineage_ancestors_graph.copy()
    host_graph.remove_edges_from(
        (u, v)
        for u, v in edges_of_kind(group_edges, EdgeKind.CONSTRAINT)
        if v in buckets and buckets[v].derivation == Derivation.ROOT
    )
    return host_graph


def _reads_every_producer(
    gid: str, producers: set[str], scope: "_PlacementScope"
) -> bool:
    """`gid` reads each producer's value: by lineage, or as its own constraint
    feeder. A feeder joined onto a group upstream is not passed on, so a host
    reaching it only through that group never sees its value."""
    feeders = {
        u for u, v in edges_of_kind(scope.group_edges, EdgeKind.CONSTRAINT) if v == gid
    }
    reach = (
        nx.ancestors(scope.lineage_only, gid) if gid in scope.lineage_only else set()
    )
    return all(p in reach or p in feeders for p in producers)


def _upstream_most(
    candidates: list[str],
    lineage_ancestors_graph: nx.DiGraph,
) -> list[str]:
    cand_set = set(candidates)
    return [
        gid
        for gid in candidates
        if not (cand_set & nx.ancestors(lineage_ancestors_graph, gid))
    ]


def _choose_groups(
    candidates: list[str],
    lineage_ancestors_graph: nx.DiGraph,
    main_lineage: set[str],
) -> tuple[str, ...]:
    upstream_most = _upstream_most(candidates, lineage_ancestors_graph)
    main_upstream = [gid for gid in upstream_most if gid in main_lineage]
    return tuple(main_upstream or upstream_most or candidates)


def _aggregated_arguments(
    bucket: GroupBucket, environment: BuildEnvironment
) -> set[str] | None:
    """The concepts a GROUP BY group's members aggregate, never their `by`."""
    out: set[str] = set()
    for address in bucket.primary_members:
        concept = environment.concepts.get(address)
        lineage = concept.lineage if concept is not None else None
        if isinstance(lineage, BuildAggregateWrapper):
            lineage = lineage.function
        if lineage is None:
            return None
        out |= {c.address for c in lineage.concept_arguments}
    return out


def _window_over_rows(gid: str, scope: "_PlacementScope") -> bool:
    """A window numbering rows by row values (`row_number() over (partition by
    city order by species)`): one over an aggregate, or at the grain of the
    select's own aggregates, numbers groups, which the aggregate's placement
    gates (187656)."""
    buckets = scope.buckets
    bucket = buckets[gid]
    if bucket.derivation != Derivation.WINDOW or any(
        _emits_group_by(g, buckets)
        and buckets[g].depth_label == bucket.depth_label
        and buckets[g].grain_components == bucket.grain_components
        for g in scope.main_lineage
    ):
        return False
    concepts = scope.environment.concepts
    return all(_numbers_rows(concepts.get(a)) for a in bucket.primary_members)


def _ranks_past_coalesced_key(
    gid: str, row_inputs: set[str], scope: "_PlacementScope"
) -> bool:
    """A window over an aggregate's groups under `union`, the atom on the
    coalesced join key: the key exists only past the merge, which the window
    reads, so the atom is its input filter (2553)."""
    bucket = scope.buckets[gid]
    return (
        bucket.derivation == Derivation.WINDOW
        and bool(row_inputs & scope.scoped_join_member_addresses)
        and _coalescing_scope(scope)
        and not row_inputs <= _partitions(bucket, scope.environment)
    )


def _numbers_rows(concept: BuildConcept | None) -> bool:
    lineage = concept.lineage if concept is not None else None
    return isinstance(
        lineage, (BuildNavigationWindowItem, BuildNumberingWindowItem)
    ) and not any(
        isinstance(c, BuildConcept) and c.is_aggregate
        for c in [*lineage.concept_arguments, *(o.expr for o in lineage.order_by)]
    )


def _window_reads(concept: BuildConcept | None) -> set[str]:
    lineage = concept.lineage if concept is not None else None
    if isinstance(lineage, BuildNavigationWindowItem):
        return {lineage.content.address}
    return (
        {c.address for c in lineage.arguments}
        if isinstance(lineage, BuildNumberingWindowItem)
        else set()
    )


def _windowed_arguments(
    bucket: GroupBucket, environment: BuildEnvironment
) -> set[str] | None:
    """The values a window's members read along its rows (`lag(max(height))
    over fc` reads the groups by `fc`); none for a numbering of the rows
    themselves (`row_number()`)."""
    reads = [_window_reads(environment.concepts.get(a)) for a in bucket.primary_members]
    return set().union(*reads) if reads and all(reads) else None


def _rows_filtered_by(
    gid: str, chosen: tuple[str, ...], scope: "_PlacementScope", memo: dict[str, bool]
) -> bool:
    """Whether every row `gid` reads passed through a chosen host. An aggregate
    reads the groups producing what it aggregates; any other group its row
    stream, beside aggregate values joined on (which filter nothing)."""
    if gid in chosen:
        return True
    if gid in memo:
        return memo[gid]
    memo[gid] = False
    buckets = scope.buckets
    preds = [p for p in scope.host_graph.predecessors(gid) if p in buckets]
    bucket = buckets[gid]
    arguments = (
        _aggregated_arguments(bucket, scope.environment)
        if bucket.derivation in _EMITS_GROUP_BY
        else (
            _windowed_arguments(bucket, scope.environment)
            if bucket.derivation == Derivation.WINDOW
            else None
        )
    )
    feeding = (
        [p for p in preds if arguments & set(buckets[p].primary_members)]
        if arguments
        else []
    )
    # a re-sum of a partial (`count(x) by *` over `count(x)` per key) reads
    # the partial's rows, never the columns it names
    if arguments and not feeding:
        feeding = [
            p
            for p in preds
            if buckets[p].derivation in _EMITS_GROUP_BY
            and buckets[p].depth_label not in NESTED_DEPTHS
        ]
    if feeding:
        result = all(_rows_filtered_by(p, chosen, scope, memo) for p in feeding)
    else:
        filtered = [_rows_filtered_by(p, chosen, scope, memo) for p in preds]
        result = any(filtered) and all(
            ok
            or buckets[p].derivation in _EMITS_GROUP_BY
            or buckets[p].depth_label in NESTED_DEPTHS
            for p, ok in zip(preds, filtered)
        )
    memo[gid] = result
    return result


def _set_keyed_by_its_groups(gid: str, scope: "_PlacementScope") -> bool:
    """A set whose condition needs a group of an aggregate whose keys
    determine its value (`tree_form ? max(height) by city, tree_form > 2`):
    the group forms only where a gated row holds that value, so a value read
    off an ungated row is one a gated row also has. Not where the keys miss
    the value: B's broadleaf passed by its city's count, which no gated
    broadleaf formed (`Filters.set_rows_pass_an_or_gate`)."""
    env = scope.environment
    sets = [
        (lineage.where.conditional, content.address)
        for member in scope.buckets[gid].primary_members
        if isinstance(lineage := env.concepts[member].lineage, BuildFilterItem)
        and isinstance(content := lineage.content, BuildConcept)
    ]
    return any(
        arg.is_aggregate
        and arg.address not in args_holding_on_absent(condition)
        and arg.grain is not None
        and (keys := set(pairing_keys(arg.grain.components)))
        and build_fd_determines_all(env, keys, {value})
        for condition, value in sets
        for arg in condition.row_arguments
    )


def _hosts_reading_unfiltered_rows(
    chosen: tuple[str, ...],
    candidates: list[str],
    scope: "_PlacementScope",
    windows: bool = False,
    atom: BoolExpr | None = None,
) -> tuple[str, ...]:
    """Aggregates below a GROUP BY host that read rows the host never filtered.

    A host's aggregate value joined beside another row stream (a filtered
    aggregate's condition `sum(x) by *` beside the root rows it is evaluated on)
    filters only the rows that value is computed from; the consumer aggregates
    the other stream, so it hosts the atom itself. So does a window numbering
    rows, below the host or beside it (`windows`;
    `Filters.window_counts_ungated_rows`, `Filters.window_beside_host_counts_ungated_rows`),
    unless the atom reads a set, which a window's input filter cannot render
    (240967)."""
    buckets = scope.buckets
    host_graph = scope.host_graph
    if not any(_emits_group_by(gid, buckets) for gid in chosen):
        return ()
    below = set().union(*(nx.descendants(host_graph, gid) for gid in chosen))
    row_inputs = {c.address for c in atom.row_arguments} if atom else set()
    pool = [
        gid
        for gid in candidates
        if gid in scope.main_lineage
        and (
            gid in below
            and (
                buckets[gid].derivation in _EMITS_GROUP_BY
                or _derives_atom_input(buckets[gid], row_inputs)
            )
            or windows
            and _window_over_rows(gid, scope)
        )
    ]
    # a set's own rows pass the gate too, once the groups they read are hosted
    set_filters = (
        [
            gid
            for gid in below
            if gid in scope.main_lineage
            and buckets[gid].derivation == Derivation.FILTER
            and (gid in candidates or not _set_keyed_by_its_groups(gid, scope))
        ]
        if IN_SET_PLAN.get()
        else []
    )
    hosts = tuple(chosen)
    # an added host filters only what reads through it: re-check the rest
    while True:
        memo: dict[str, bool] = {}
        extra = [gid for gid in pool if not _rows_filtered_by(gid, hosts, scope, memo)]
        if not extra:
            # gated on the row scan they read, which joins the atom's
            # aggregates as columns
            extra = [
                root
                for gid in set_filters
                if not _rows_filtered_by(gid, hosts, scope, memo)
                and not _pairs_on_gated_group(gid, hosts, atom, scope)
                for root in _row_scans(gid, scope) or [gid]
                if root not in hosts
            ]
            set_filters = []
        if not extra:
            return hosts[len(chosen) :]
        hosts += tuple(_upstream_most(extra, host_graph))


def _derives_atom_input(bucket: GroupBucket, row_inputs: set[str]) -> bool:
    """A scalar group recomputing what the atom reads: below a GROUP BY host it
    reads the host's values beside rows the host never filtered, so the value
    it shows is the unfiltered one (`order_status` of `min(amount) by user_id`
    hosted at that aggregate)."""
    return bucket.derivation == Derivation.BASIC and bool(
        row_inputs & set(bucket.primary_members)
    )


def _row_scans(gid: str, scope: "_PlacementScope") -> list[str]:
    """The scans `gid` reads; beside a scan of rows, a dimension peel holds
    entities the gate reads nothing of."""
    scans = [
        p
        for p in scope.host_graph.predecessors(gid)
        if p in scope.buckets and scope.buckets[p].derivation == Derivation.ROOT
    ]
    return [p for p in scans if not scope.buckets[p].anchor_keys] or scans


def _final_pairs_set_gates(atom: BoolExpr, scope: "_PlacementScope") -> bool:
    """Whether FINAL can re-apply a membership atom: each aggregate it reads
    beside the set pairs on keys a select-phase contributor holds, or looks
    up off a held key (`max(height) by tree_form` beside rows holding
    `species`). A key only the rows' identity determines (`city` of `tree_id`)
    is no column the contributor planned, and a gate that holds on an absent
    group is carried on a side holding its keys outright: else FINAL would
    pair the gate on nothing."""
    held = {c.address for c in scope.mandatory_list}
    for gid in scope.group_graph.predecessors(FINAL_NODE_ID):
        if gid not in scope.nested_ids and (b := scope.buckets.get(gid)) is not None:
            held |= set(b.primary_members) | scope.carried[gid]
    environment = scope.environment
    identities = {k for k in held if strict_fd_determines_all(environment, {k}, held)}
    looked_up = strict_fd_closure(environment, held - identities) | held
    absent = args_holding_on_absent(atom)
    return all(
        set(pairing_keys(c.grain.components))
        <= (held if c.address in absent else looked_up)
        for c in atom.row_arguments
        if c.is_aggregate
    )


@dataclass(frozen=True)
class _FilteredBranch:
    """What the chosen hosts' filtered branch covers and shows FINAL."""

    chosen: tuple[str, ...]
    mandatory: set[str]
    covered: set[str]
    unfiltered: set[str]
    final_exposable: set[str]
    collapsing_hosts: list[GroupBucket]
    covered_members: set[str]
    regrouped: set[str]
    held: list[set[str]]
    suppliers: list[str]

    @property
    def all_collapsing(self) -> bool:
        """Every host emits a GROUP BY."""
        return bool(self.chosen) and len(self.collapsing_hosts) == len(self.chosen)


def _covered_groups(
    chosen_groups: tuple[str, ...], atom: BoolExpr, scope: "_PlacementScope"
) -> tuple[set[str], set[str]]:
    """The hosts' downstream cover, less the filter streams it reads unfiltered."""
    covered: set[str] = set(chosen_groups)
    for gid in chosen_groups:
        covered |= nx.descendants(scope.group_graph, gid)
    unfiltered = _unfiltered_filter_streams(covered, chosen_groups, atom, scope)
    covered -= unfiltered
    return covered, unfiltered


def _final_exposable(scope: "_PlacementScope") -> set[str]:
    """Inputs FINAL can read off its own contributors, condition-phase groups
    included: a population twin merges into FINAL keyed by its grain."""
    final_exposable: set[str] = set()
    for gid in scope.group_graph.predecessors(FINAL_NODE_ID):
        b = scope.buckets.get(gid)
        if b is not None:
            final_exposable |= set(b.primary_members) | scope.carried[gid]
    return final_exposable


def _branch_outputs(
    covered: set[str], chosen_groups: tuple[str, ...], scope: "_PlacementScope"
) -> tuple[set[str], set[str], list[set[str]]]:
    """Outputs the filtered branch itself supplies: the hosts' own columns and
    what their descendants compute, the keys it regroups by, and each covered
    group's held columns. A descendant's grain keys are not counted, since
    they may ride through from an unfiltered parent."""
    buckets = scope.buckets
    covered_members: set[str] = set()
    regrouped: set[str] = set()
    held: list[set[str]] = []
    for gid in covered:
        if gid not in buckets:
            continue
        own = set(buckets[gid].primary_members)
        covered_members |= own
        if gid in chosen_groups:
            own |= scope.carried[gid] | set(buckets[gid].grain_components)
            covered_members |= own
        elif buckets[gid].derivation in GROUPING_DERIVATIONS:
            own |= set(buckets[gid].grain_components)
            regrouped |= set(buckets[gid].grain_components)
        held.append(own)
    return covered_members, regrouped, held


def _delivered_keys(
    covered: set[str],
    chosen_groups: tuple[str, ...],
    suppliers: list[str],
    mandatory_addrs: set[str],
    scope: "_PlacementScope",
) -> set[str]:
    """The columns some group showing an output carries on to FINAL."""
    buckets = scope.buckets
    carried = scope.carried
    group_graph = scope.group_graph
    environment = scope.environment
    delivered = set().union(
        *(
            set(buckets[gid].primary_members)
            | set(buckets[gid].grain_components)
            | carried[gid]
            for gid in suppliers
        )
    )
    # a host shows its own keys when every other stream showing an output
    # is one of its inputs (`fc` and `v0` of a min by `fc, v0`)
    for gid in chosen_groups:
        inputs = nx.ancestors(group_graph, gid)
        if gid in buckets and not any(
            other not in covered
            and other not in inputs
            and other in buckets
            and buckets[other].depth_label not in NESTED_DEPTHS
            and set(buckets[other].primary_members) & mandatory_addrs
            for other in group_graph.predecessors(FINAL_NODE_ID)
        ):
            delivered |= set(buckets[gid].grain_components)
    # a covered group FINAL reads keyed on the row identity pins each of
    # its rows (`tree_id` beside a window over its filters)
    row_columns = {
        c.address
        for c in environment.concepts.values()
        if c.derivation == Derivation.ROOT and not c.is_aggregate
    }
    for gid in covered & set(group_graph.predecessors(FINAL_NODE_ID)):
        if (
            gid in buckets
            and buckets[gid].depth_label not in NESTED_DEPTHS
            and build_fd_determines_all(
                environment, buckets[gid].grain_components, row_columns
            )
        ):
            delivered |= set(buckets[gid].grain_components)
    return delivered


def _filtered_branch(
    chosen_groups: tuple[str, ...], atom: BoolExpr, scope: "_PlacementScope"
) -> _FilteredBranch:
    """The cover hosting the atom at `chosen_groups` filters, and what it shows."""
    buckets = scope.buckets
    mandatory_addrs = {c.address for c in scope.mandatory_list}
    covered, unfiltered = _covered_groups(chosen_groups, atom, scope)
    final_exposable = _final_exposable(scope)
    collapsing_hosts = [
        buckets[gid] for gid in chosen_groups if _emits_group_by(gid, buckets)
    ]
    covered_members, regrouped, held = _branch_outputs(covered, chosen_groups, scope)
    # a host's keys pin FINAL's rows only as far as a group showing an output
    # carries them on: one regrouped past (`min(count(x) by city, species)
    # over city`) leaves the finer key to an unfiltered stream
    # (one-row totals alone beside no unfiltered stream leave them as they were)
    suppliers = [
        gid
        for gid in covered
        if gid in buckets and set(buckets[gid].primary_members) & mandatory_addrs
    ]
    if unfiltered or any(not _is_global(buckets[gid]) for gid in suppliers):
        delivered = _delivered_keys(
            covered, chosen_groups, suppliers, mandatory_addrs, scope
        )
        held = [own & delivered for own in held]
    return _FilteredBranch(
        chosen_groups,
        mandatory_addrs,
        covered,
        unfiltered,
        final_exposable,
        collapsing_hosts,
        covered_members,
        regrouped,
        held,
        suppliers,
    )


def _collapsed_hosts_reapply(
    atom: BoolExpr,
    row_inputs: set[str],
    looked_up: set[str],
    branch: _FilteredBranch,
    scope: "_PlacementScope",
) -> bool:
    """Whether FINAL re-applies an atom every host collapses by GROUP BY."""
    buckets = scope.buckets
    environment = scope.environment
    mandatory_addrs = branch.mandatory
    keys = mandatory_addrs & set().union(
        *(buckets[gid].grain_components for gid in branch.covered if gid in buckets)
    )
    keys -= _filters_the_keys_decide(keys, environment)
    # a filter stream shown beside the host never passed the atom: at the
    # select grain and read by FINAL alone, its rows are FINAL's (a
    # regrouped or windowed one's are not), which hold the row values the
    # atom reads (`tag` of a set gate is no column of them); so are they
    # where the filtered branch keys no shown column, which then pins none
    # (`Filters.filter_beside_host_owes_gate`)
    shown_unfiltered = {
        c.address for c in atom.row_arguments if not c.is_aggregate
    } <= mandatory_addrs and any(
        (set(buckets[gid].grain_components) <= mandatory_addrs or not keys)
        and set(scope.group_graph.successors(gid)) == {FINAL_NODE_ID}
        for gid in branch.unfiltered
        if gid in buckets
    )
    return row_inputs <= branch.final_exposable and (
        shown_unfiltered
        # under `union` every side pads: a shown column off a stream the
        # hosts never filtered brings FINAL that stream's rows. FINAL
        # re-applies an atom rejecting its padding, keyed by the join
        # key it shows (a gate by another key pairs on nothing there)
        or bool(looked_up)
        and bool(scope.scoped_join_member_addresses)
        and _coalescing_scope(scope)
        and bool(padding_disjuncts(atom))
        and _aggregate_keys(atom) <= scope.scoped_join_member_addresses
        and _keys_shown(_aggregate_keys(atom), mandatory_addrs, environment)
        or (not branch.suppliers and _gate_keys_own_its_rows(atom, environment))
        or not any(
            build_fd_determines_all(environment, own, keys) for own in branch.held
        )
    )


def _uncovered_contributor_reapplies(
    gid: str,
    b: GroupBucket,
    atom: BoolExpr,
    row_inputs: set[str],
    branch: _FilteredBranch,
    scope: "_PlacementScope",
) -> bool:
    """Whether select-phase group `gid`, outside the cover and showing an
    output, brings FINAL rows the atom must be re-applied on."""
    if gid in branch.covered:
        return False
    if b.depth_label in NESTED_DEPTHS:
        return False
    mandatory_addrs = branch.mandatory
    members = set(b.primary_members) | scope.carried[gid]
    if not (members & mandatory_addrs):
        return False
    if row_inputs <= members:
        return True
    # a filter shown beside the host read its rows past it
    # (`_unfiltered_filter_streams`): FINAL re-applies the atom on them,
    # unless a window numbered them first (240133)
    if (
        gid in branch.unfiltered
        and _read_by_final_alone(gid, scope)
        and _aggregate_keys(atom)
        and not _pairs_on_host_grain(gid, branch.chosen, scope)
        and row_inputs <= branch.final_exposable
    ):
        return True
    # The atom is hosted at an aggregate as a pre-aggregation filter, and
    # that filter reaches this contributor's rows only through a join on
    # the host's grain. When the contributor must reach FINAL (it alone
    # supplies a mandatory output) and the atom is not decided per group
    # (a row key compared against a population twin, a row-grain flag
    # derived from an aggregate), the join fans the surviving groups back
    # out to every row, so re-apply at FINAL, which can read the inputs
    # off its other contributors. A dimension projection whose outputs
    # the host grain determines is pinned by that join and needs none,
    # unless the atom holds on a group the host never formed: the join
    # then keeps the rows it rejected, padded like a key with no rows,
    # and FINAL can read the atom's columns on its own rows: a column finer
    # than the host grain has no value there, only one off a group keyed
    # on nothing FINAL holds.
    own_outputs = (members & mandatory_addrs) - branch.covered_members
    if not (branch.all_collapsing and own_outputs):
        return False
    environment = scope.environment
    collapsing_hosts = branch.collapsing_hosts
    accepts_absent = holds_on_absent_group(atom)
    if any(
        build_fd_determines_all(environment, host.grain_components, own_outputs)
        for host in collapsing_hosts
    ):
        return accepts_absent and _final_reads_at_host_grain(
            atom, collapsing_hosts, environment
        )
    return accepts_absent or (
        row_inputs <= branch.final_exposable
        and not all(
            _decided_per_group(row_inputs, host, scope.buckets)
            for host in collapsing_hosts
        )
    )


def _uncovered_exposing_output_contributor(
    chosen_groups: tuple[str, ...], atom: BoolExpr, scope: "_PlacementScope"
) -> bool:
    """Whether some select-phase group producing a mandatory output sits outside
    the chosen hosts' downstream cover AND can expose every atom input, i.e. an
    unfiltered projection of the same row universe re-enters the FINAL merge.

    Hosting an atom at its upstream-most candidate filters that branch, but a
    sibling output projection (a row-grain label beside a coarser-grain window)
    joins FINAL on a coarser key and fans the filtered rows back out to the
    unfiltered universe, so the WHERE is re-applied on the final select. Only
    trip when the uncovered group can expose the inputs (else the FINAL WHERE
    would reference an unsourced concept; an uncovered contributor keyed 1:1 by
    row identity is pinned by the join and needs no re-filter, and its groups
    can't expose derived condition inputs, so it skips here). Condition-phase
    (d1) groups are skipped as contributors: they feed the WHERE side channel,
    never a mandatory output, so they cannot be the unfiltered projection that
    re-fans the universe. (They DO receive row atoms, see
    `_nested_scope_swallows_atom`, just not as outputs.)"""
    row_inputs = {c.address for c in atom.row_arguments}
    branch = _filtered_branch(chosen_groups, atom, scope)
    # every output is the filtered branch's own, a group key it regroups the
    # kept rows by included (`tree_form` of `min(sum(x) by city, species)`):
    # FINAL reads nothing an unfiltered row stream adds. Keys split over two
    # branches (`city` off one, `tree_form` off another) are paired by a row
    # stream the atom never filtered (`SelectGrain.split_keys_pair_unkept`).
    # a lookup a host's grain determines (`tree_form` of `species`) adds no rows
    looked_up = branch.mandatory - branch.covered_members - branch.regrouped
    if branch.all_collapsing and (
        not looked_up
        or any(
            build_fd_determines_all(scope.environment, host.grain_components, looked_up)
            for host in branch.collapsing_hosts
        )
    ):
        return _collapsed_hosts_reapply(atom, row_inputs, looked_up, branch, scope)
    return any(
        _uncovered_contributor_reapplies(gid, b, atom, row_inputs, branch, scope)
        for gid, b in scope.buckets.items()
    )


def _aggregate_keys(atom: BoolExpr) -> set[str]:
    """The keys of the aggregates `atom` reads: what FINAL pairs a re-applied
    gate on, none for totals alone."""
    return {
        k
        for c in atom.row_arguments
        if c.is_aggregate
        for k in pairing_keys(c.grain.components)
    }


def _keys_shown(keys: set[str], shown: set[str], environment: BuildEnvironment) -> bool:
    """Every key shown, itself or by a mate it is joined to."""
    groups = environment.scoped_join_relations()
    return all(k in shown or any(k in g and g & shown for g in groups) for k in keys)


def _row_columns(atom: BoolExpr) -> set[str]:
    return {c.address for c in atom.row_arguments if not c.is_aggregate}


def _gate_keys_own_its_rows(atom: BoolExpr, environment: BuildEnvironment) -> bool:
    """FINAL can re-apply `atom` at its aggregates' keys: they determine every
    row column it reads (`tag in (...) or count(x) by species` is no gate by
    `species`)."""
    keys = _aggregate_keys(atom)
    return bool(keys) and build_fd_determines_all(environment, keys, _row_columns(atom))


def _filters_the_keys_decide(keys: set[str], environment: BuildEnvironment) -> set[str]:
    """Filtered values whose content the other keys determine (`(sum(x) by
    fc) ? c` beside `fc`): no key of the rows. A filtered row value
    (`height ? c`) keys them as its content does."""
    plain = {k for k in keys if environment.concepts[k].derivation != Derivation.FILTER}
    return {
        k
        for k in keys - plain
        if isinstance(lineage := environment.concepts[k].lineage, BuildFilterItem)
        and isinstance(content := lineage.content, BuildConcept)
        and content.grain is not None
        and build_fd_determines_all(
            environment, plain, set(pairing_keys(content.grain.components))
        )
    }


@contextmanager
def planning_a_set() -> Iterator[None]:
    """A set planned under the WHERE re-applies no gate on its own rows
    (`_unfiltered_filter_streams`)."""
    token = IN_SET_PLAN.set(True)
    try:
        yield
    finally:
        IN_SET_PLAN.reset(token)


def _unfiltered_filter_streams(
    covered: set[str],
    chosen: tuple[str, ...],
    atom: BoolExpr,
    scope: "_PlacementScope",
) -> set[str]:
    """Filter groups shown beside a host that read their rows beside it (a
    set's filter shows none): the host filters their condition's rows
    (`count(tree_id) by city` of `height ? ...`), but the rows they show
    never passed the atom
    (`Filters.gate_on_a_condition_filters_no_row`). FINAL re-applies the atom
    on their rows, so their grain must determine its aggregates' keys."""
    if IN_SET_PLAN.get():
        return set()
    memo: dict[str, bool] = {}
    shown = {c.address for c in scope.mandatory_list}
    # FINAL re-applies the atom on the filter's rows: they hold its keys
    keys = _aggregate_keys(atom)
    return {
        gid
        for gid in covered
        if gid not in chosen
        and (b := scope.buckets.get(gid)) is not None
        and b.derivation == Derivation.FILTER
        and b.depth_label not in NESTED_DEPTHS
        and shown & set(b.primary_members)
        and _reads_host_beside_rows(gid, chosen, shown, scope)
        and (
            build_fd_determines_all(scope.environment, b.grain_components, keys)
            or _read_by_final_alone(gid, scope)
        )
        and not _rows_filtered_by(gid, chosen, scope, memo)
        and not _content_hosted(b, chosen, keys | _row_columns(atom), scope)
    }


def _pairs_on_host_grain(
    gid: str, chosen: tuple[str, ...], scope: "_PlacementScope"
) -> bool:
    """`gid` reads a host's rows: a row stream's directly, or a keyed
    group's INNER on its whole grain, every aggregate its condition reads
    being the group's own. Either way its rows passed the atom."""
    buckets = scope.buckets
    reads = {
        c.address
        for m in buckets[gid].primary_members
        if isinstance(lineage := scope.environment.concepts[m].lineage, BuildFilterItem)
        for c in lineage.where.row_arguments
        if c.is_aggregate
    }
    for h in scope.group_graph.predecessors(gid):
        if h not in chosen or h not in buckets:
            continue
        if not _emits_group_by(h, buckets):
            return True
        if (
            reads
            and not _is_global(buckets[h])
            and reads <= set(buckets[h].primary_members)
        ):
            return True
    return False


def _pairs_on_gated_group(
    gid: str, chosen: tuple[str, ...], atom: BoolExpr | None, scope: "_PlacementScope"
) -> bool:
    """A set's filter reads its condition's aggregates off one group whose
    rows passed a host and whose grain decides what it shows
    (`species ? sum(height) by species < 6`): its rows passed too. Read off
    two (`sum(height) by tree_form - min(height) by species`), or off a group
    finer than none of its rows (`species ? sum(height) by city = 2`), its
    rows are the ungated scan's (`Filters.set_rows_pass_a_row_gate`). So are
    they paired on a gated group whose grain decides the gate itself (`max(height)
    by city, tree_form > 3` beside the `city, tree_form` maxima): a kept group
    keeps every row of it."""
    buckets, environment = scope.buckets, scope.environment
    lineages = [
        lineage
        for m in buckets[gid].primary_members
        if isinstance(lineage := environment.concepts[m].lineage, BuildFilterItem)
    ]
    reads = {
        c.address
        for lineage in lineages
        for c in lineage.where.row_arguments
        if c.is_aggregate
    }
    shown = {
        c.address
        for lineage in lineages
        for c in [lineage.content]
        if isinstance(c, BuildConcept)
    }
    gate_keys = (
        _aggregate_keys(atom) if atom is not None and not _row_columns(atom) else None
    )
    memo: dict[str, bool] = {}
    for h in scope.group_graph.predecessors(gid):
        if not (
            h in buckets
            and reads & set(buckets[h].primary_members)
            and _emits_group_by(h, buckets)
            and not _is_global(buckets[h])
            and _rows_filtered_by(h, chosen, scope, memo)
        ):
            continue
        grain = buckets[h].grain_components
        if (
            reads <= set(buckets[h].primary_members)
            and build_fd_determines_all(environment, grain, shown)
        ) or (
            gate_keys is not None
            and build_fd_determines_all(environment, grain, gate_keys)
        ):
            return True
    return False


def _read_by_final_alone(gid: str, scope: "_PlacementScope") -> bool:
    """FINAL reads `gid`'s rows, directly or through a row value derived off
    them (`coalesce(tree_form, 'none')` beside `tree_form ? c`)."""
    graph, buckets = scope.group_graph, scope.buckets
    return all(
        succ == FINAL_NODE_ID
        or (
            (b := buckets.get(succ)) is not None
            and b.derivation == Derivation.BASIC
            and set(graph.successors(succ)) == {FINAL_NODE_ID}
        )
        for succ in graph.successors(gid)
    )


def _reads_host_beside_rows(
    gid: str, chosen: tuple[str, ...], shown: set[str], scope: "_PlacementScope"
) -> bool:
    """`gid` reads a host directly, or through the filter of a set its
    condition reads (`tree_form ? sum(height) by * != 3` under `species ?
    tree_form in (...)`): neither passes the host's rows on to it."""
    for pred in scope.group_graph.predecessors(gid):
        if pred in chosen:
            return True
        b = scope.buckets.get(pred)
        if (
            b is not None
            and b.derivation == Derivation.FILTER
            and not shown & set(b.primary_members)
            and _reads_host_beside_rows(pred, chosen, shown, scope)
        ):
            return True
    return False


def _content_hosted(
    bucket: GroupBucket,
    chosen: tuple[str, ...],
    gate_keys: set[str],
    scope: "_PlacementScope",
) -> bool:
    """Every filtered value's content is a host's own aggregate or key
    (`(sum(x) by fc) ? ...` or `fc ? ...` over a host by `fc`): the filter's
    rows are that host's groups, which passed the atom
    (`Filters.hosted_key_passed_gate`)."""
    hosted = {
        m
        for h in chosen
        if h in scope.buckets and _emits_group_by(h, scope.buckets)
        for m in (*scope.buckets[h].primary_members, *scope.buckets[h].grain_components)
    }
    lineages = [
        lineage
        for m in bucket.primary_members
        if (c := scope.environment.concepts.get(m)) is not None
        and isinstance(lineage := c.lineage, BuildFilterItem)
    ]
    contents = [lineage.content for lineage in lineages]
    keys = set(bucket.grain_components) - set(bucket.primary_members)
    # a hosted aggregate passed the gate per its own groups: keys finer than
    # its grain split them into rows that never met it, unless its grain keys
    # all the gate reads (24185; 360768, 399191,
    # `Filters.finer_filter_rows_owe_gate`)
    # a row function of the keys is a value of a host whose groups the keys
    # name one to one (`tree_form ? ...` keyed by `species` over a by-species
    # host); keys naming no host's groups name rows that never passed (260615)
    on_host_groups = any(
        h in scope.buckets
        and _names_groups(keys, scope.buckets[h], scope)
        and _groups_reach_final(h, scope)
        for h in chosen
    )
    # rows keyed one to one by a host of an aggregate the condition reads are
    # that host's groups, which passed (424050)
    read = {
        c.address
        for lineage in lineages
        for c in lineage.where.row_arguments
        if c.is_aggregate
    }
    on_read_groups = any(
        h in scope.buckets
        and read & set(scope.buckets[h].primary_members)
        and _names_groups(keys, scope.buckets[h], scope)
        for h in chosen
    )
    return bool(contents) and all(
        isinstance(content, BuildConcept)
        and content.address in hosted
        and (
            (
                content.is_aggregate
                and content.grain is not None
                and (
                    on_read_groups
                    or any(
                        build_fd_determines_all(
                            scope.environment,
                            set(pairing_keys(content.grain.components)),
                            target,
                        )
                        for target in (keys, gate_keys)
                    )
                )
            )
            or (
                not content.is_aggregate
                and on_host_groups
                and build_fd_determines_all(scope.environment, keys, {content.address})
            )
        )
        for content in contents
    )


def _groups_reach_final(gid: str, scope: "_PlacementScope") -> bool:
    """FINAL reads `gid`'s groups as they are: through a group at least as
    fine showing an output, `gid` itself included. A window regrouping them by a coarser key (`sum(count(x))
    over (partition by city)` of the `city, species` counts) pins no row of
    them (`Filters.regrouped_host_pins_no_row`)."""
    graph, buckets = scope.group_graph, scope.buckets
    grain = buckets[gid].grain_components
    shown = {c.address for c in scope.mandatory_list}
    stack, seen = [gid], {gid}
    while stack:
        current = stack.pop()
        for succ in graph.successors(current):
            if succ == FINAL_NODE_ID:
                if shown & set(buckets[current].primary_members):
                    return True
                continue
            b = buckets.get(succ)
            if (
                succ not in seen
                and b is not None
                and build_fd_determines_all(
                    scope.environment, b.grain_components, grain
                )
            ):
                seen.add(succ)
                stack.append(succ)
    return False


def _names_groups(keys: set[str], host: GroupBucket, scope: "_PlacementScope") -> bool:
    """`keys` name a keyed host's groups one to one."""
    grain = host.grain_components
    return (
        host.derivation in _EMITS_GROUP_BY
        and not _is_global(host)
        and build_fd_determines_all(scope.environment, keys, grain)
        and build_fd_determines_all(scope.environment, grain, keys)
    )


def _final_reads_at_host_grain(
    atom: BoolExpr, hosts: list[GroupBucket], environment: BuildEnvironment
) -> bool:
    """Every row column `atom` reads is a function of a host's grain, the grain
    FINAL's rows hold. A finer column (`city` beside a `by species` host) has
    no value on a FINAL row: FINAL could only read it off a group keyed on
    nothing it holds."""
    columns = {c.address for c in atom.row_arguments if not c.is_aggregate}
    return any(
        build_fd_determines_all(environment, host.grain_components, columns)
        for host in hosts
    )


def _decided_per_group(
    row_inputs: set[str], host: GroupBucket, buckets: dict[str, GroupBucket]
) -> bool:
    """Whether every row input of an atom is fixed within one of `host`'s
    groups: a column of the host itself, or produced at a grain the host's
    grain covers. A ROOT-produced input (no grain of its own) counts only as
    a host column."""
    host_columns = set(host.grain_components) | set(host.primary_members)
    for addr in row_inputs:
        if addr in host_columns:
            continue
        producers = [
            b
            for b in buckets.values()
            if b is not host
            and addr in b.primary_members
            and b.derivation != Derivation.ROOT
        ]
        if not producers or not all(
            b.grain_components and set(b.grain_components) <= set(host.grain_components)
            for b in producers
        ):
            return False
    return True


def _reads_past_region_domain(row_inputs: set[str], scope: "_PlacementScope") -> bool:
    """Whether the atom is tested where a region domain's rows join back
    (`restated_over_region`, the rule that gave the region its domain): at
    FINAL, or at an aggregate the domain feeds. A null-rejecting atom over an
    absent value never gets here: it empties the region, and an empty region
    gets no domain."""
    for gid, bucket in scope.buckets.items():
        if not bucket.extent_spans:
            continue
        region = scope.keyspace.region_of(bucket.extent_spans)
        assert region is not None, bucket.extent_spans
        held = set(bucket.primary_members) | scope.carried[gid]
        if any(
            restated_over_region(
                address,
                region,
                held,
                scope.keyspace,
                scope.mandatory_list,
                scope.environment,
            )
            for address in row_inputs
        ):
            return True
    return False


def _over_aggregates_by_span(
    row_inputs: set[str],
    buckets: dict[str, GroupBucket],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    """Every input is an aggregate keyed on a region domain's spans: a value
    per member of the region, 0 on the member no fact row references."""
    spans = [
        keyspace.entities_of(bucket.extent_spans)
        for bucket in buckets.values()
        if bucket.extent_spans
    ]
    if not spans or not row_inputs:
        return False
    for address in row_inputs:
        concept = environment.concepts.get(address)
        if concept is None or not isinstance(concept.lineage, BuildAggregateWrapper):
            return False
        keys = keyspace.keys_of(address)
        if not keys or not any(keys <= s for s in spans):
            return False
    return True


def _grain_within_a_span(bucket: GroupBucket, buckets: dict[str, GroupBucket]) -> bool:
    grain = set(bucket.grain_components)
    return bool(grain) and any(
        grain <= b.extent_spans for b in buckets.values() if b.extent_spans
    )


def _lineage_closure(addresses: set[str], environment: BuildEnvironment) -> set[str]:
    """`addresses` and every concept their lineage reads, transitively."""
    seen: set[str] = set()
    stack = list(addresses)
    while stack:
        address = stack.pop()
        if address not in seen:
            seen.add(address)
            stack.extend(lineage_reads(address, environment))
    return seen


def _region_domain_grouping_hosts(
    candidates: list[str],
    buckets: dict[str, GroupBucket],
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
) -> tuple[str, ...]:
    """The candidate grouping groups a region domain feeds. Such a group is
    evaluated over the region's rows (`count(order_id) by customer_id`,
    `count(customer_id) by status`): the domain's rows and the solid stream
    unite on its input, below FINAL, so an atom restated "where the domain's
    rows join back" belongs there, on every united row before the aggregate.
    Restated at FINAL instead it would filter aggregated rows by a per-row
    value (fanning out through its producer, or silently dropping the rows
    the aggregate should have lost)."""
    return tuple(
        gid
        for gid in candidates
        if _emits_group_by(gid, buckets)
        and any(
            pred in buckets
            and buckets[pred].extent_spans
            and edge_kind(group_edges, pred, gid) == EdgeKind.LINEAGE
            for pred in group_graph.predecessors(gid)
        )
    )


def _window_hosts(
    candidates: list[str], buckets: dict[str, GroupBucket]
) -> tuple[str, ...]:
    """The select-phase windows over the rows: the WHERE keeps their rows
    before they rank them (a pre-window input filter), as it does where
    nothing pads. FINAL still tests the region's rows."""
    return tuple(
        gid for gid in candidates if buckets[gid].derivation == Derivation.WINDOW
    )


def _outputs_beside_hosts(
    hosts: tuple[str, ...],
    buckets: dict[str, GroupBucket],
    mandatory_list: list[BuildConcept],
) -> bool:
    """Whether the statement outputs a row value no grouping host emits
    (`customer_id` beside `count(customer_id) by status`). FINAL reads it off
    the united row stream, unfiltered by the hosts' input atom, so the atom
    is applied there too."""
    emitted: set[str] = set()
    for gid in hosts:
        emitted |= set(buckets[gid].grain_components) | set(
            buckets[gid].primary_members
        )
    return any(c.address not in emitted for c in mandatory_list)


def _domain_rows_beside_hosts(
    hosts: tuple[str, ...],
    buckets: dict[str, GroupBucket],
    group_graph: nx.DiGraph,
    mandatory_list: list[BuildConcept],
) -> bool:
    """Whether a region domain no host reads holds an output: FINAL unites its
    rows (the customers beside `max(target) by customer_id`, fed by the
    buckets) with the hosts' filtered ones, so the atom is applied there too."""
    outputs = {c.address for c in mandatory_list}
    feeding = {pred for gid in hosts for pred in group_graph.predecessors(gid)}
    return any(
        bucket.extent_spans
        and gid not in feeding
        and outputs & set(bucket.primary_members)
        for gid, bucket in buckets.items()
    )


def _hosts_carrying_condition_grain(
    restricted: list[str],
    row_inputs: set[str],
    buckets: dict[str, GroupBucket],
    group_own_keys: dict[str, set[str]],
) -> list[str]:
    """Hosts that can pair a condition-phase aggregate's branch: an atom over
    `sum(amount) by status` joins that branch on `status`, so a host without
    the grain (the ROOT scan, when `status` is a derivation of a sibling
    group) cannot render it (`Missing source map entry`). Leaves the pool
    alone when no host carries the grain."""
    grains: list[set[str]] = [
        set(b.grain_components)
        for b in buckets.values()
        if b.derivation in _EMITS_GROUP_BY
        and b.depth_label in NESTED_DEPTHS
        and b.grain_components
        and row_inputs & set(b.primary_members)
    ]
    if not grains:
        return restricted
    carrying = [
        gid
        for gid in restricted
        if all(grain <= group_own_keys.get(gid, set()) for grain in grains)
    ]
    return carrying or restricted


def _grouping_barrier_host(
    candidates: list[str],
    dropped_hosts: list[str],
    row_inputs: set[str],
    group_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    row_windows: frozenset[str] = frozenset(),
    ranked: frozenset[str] = frozenset(),
) -> tuple[str, ...]:
    """The last groups at which the atom's inputs still exist as raw columns.

    A GROUP BY candidate downstream of EVERY dropped boundary host has the
    completion merge as its own input, so the coalesced axis is a real column
    there. Above it the axis is gone: a grouping group can only emit a column
    it groups by, and this one's grain excludes the inputs, so routing to FINAL
    makes FINAL demand an un-grouped column and the binder rejects the CTE
    (`by rollup` + a multi-key `subset join`).

    This is about column SURVIVAL, and so applies to any GROUP BY, standard or
    not. It is a different question from `nulls_grouping_keys` (which is about
    subtotal rows NULLing keys that do survive); rollup happens to fail both.

    ``dropped_hosts`` may be empty: an atom spanning two probe producers (`w.wk
    is not null or c.ck is not null`) is hostable at neither boundary alone, so
    nothing gets dropped and the only candidate left is the GROUP BY where both
    probes reconverge as raw columns. That group is still the right host: the
    `all(...)` below is vacuously true, and the GROUP BY / grain checks carry
    the decision on their own.

    A window over the joined rows (`row_windows`) is such a barrier too: it
    ranks the rows the WHERE kept, so the atom is its pre-window input filter
    (`Rowsets.window_ranks_kept_joined_rows`).

    Of several barriers, each one no other feeds: a coarser aggregate rolled
    up from a finer one's groups (`sum(t.w0) by r.v0` off `sum(t.w0)` at
    `r.v0, t.w0`) reads them filtered, and FINAL shows the finer one too
    (`Rollup.reaggregated_sum_is_partial`); two sibling aggregates over the
    joined rows each filter their own input.

    An aggregate whose groups a window numbers (`ranked`) is a barrier even
    where it groups by the atom's inputs: the window ranks every group, so
    the atom filters its input (`Rowsets.window_ranks_kept_groups`)."""
    barriers = [
        gid
        for gid in candidates
        if _is_barrier(
            gid, dropped_hosts, row_inputs, group_graph, buckets, row_windows, ranked
        )
    ]
    return tuple(
        gid for gid in barriers if not nx.ancestors(group_graph, gid) & set(barriers)
    )


def _ranked_aggregates(
    candidates: list[str],
    row_windows: frozenset[str],
    row_inputs: set[str],
    scope: "_PlacementScope",
) -> frozenset[str]:
    """The groups a window over an aggregate's groups reads. An atom on a join
    key too, under `union` as well: the window renders as its own CTE, so left
    to FINAL it filters the ranks, not the rows ranked (1891, 2553)."""
    buckets = scope.buckets
    return frozenset(
        p
        for gid in candidates
        if gid in buckets
        and buckets[gid].derivation == Derivation.WINDOW
        and gid not in row_windows
        and not row_inputs <= _partitions(buckets[gid], scope.environment)
        for p in scope.group_graph.predecessors(gid)
    )


def _partitions(bucket: GroupBucket, environment: BuildEnvironment) -> set[str]:
    """The columns every window of the group partitions by: a WHERE on them
    keeps or drops whole partitions, so ranks hold either side of it."""
    overs = [
        {c.address for c in lineage.over}
        for a in bucket.primary_members
        if (c := environment.concepts.get(a)) is not None
        and isinstance(
            lineage := c.lineage, (BuildNavigationWindowItem, BuildNumberingWindowItem)
        )
    ]
    return set.intersection(*overs) if overs else set()


def _is_barrier(
    gid: str,
    dropped_hosts: list[str],
    row_inputs: set[str],
    group_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    row_windows: frozenset[str],
    ranked: frozenset[str] = frozenset(),
) -> bool:
    ancestors = nx.ancestors(group_graph, gid)
    if gid in row_windows:
        return bool(dropped_hosts) and all(h in ancestors for h in dropped_hosts)
    bucket = buckets.get(gid)
    return (
        bucket is not None
        and bucket.derivation in _EMITS_GROUP_BY
        # a WHERE aggregate's input reads every row, whatever the WHERE keeps
        and bucket.depth_label not in NESTED_DEPTHS
        and (gid in ranked or not row_inputs <= set(bucket.grain_components))
        and all(host in ancestors for host in dropped_hosts)
    )


def _final_reads_unfiltered_aggregate(
    barriers: tuple[str, ...], group_graph: nx.DiGraph, buckets: dict[str, GroupBucket]
) -> bool:
    """An aggregate besides the barrier feeds FINAL: it read the joined
    rows the barrier never filtered, so a FINAL reapply filters its output,
    not its input (`count(r.city)` beside a `by *` total, under a WHERE on
    `r.v0`). A WHERE on the join key reaches it through either side."""
    return any(
        node not in barriers
        and node in buckets
        and buckets[node].derivation == Derivation.AGGREGATE
        for node in group_graph.predecessors(FINAL_NODE_ID)
    )


def _barrier_keyed_by_shown(
    barriers: tuple[str, ...],
    shown: set[str],
    group_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    scope: "_PlacementScope",
) -> bool:
    """A barrier grouped by every column FINAL shows and does not compute
    beside it: FINAL's rows are that barrier's, filtered already (202). Not
    under `union`, several barriers may do so between them, and determine a
    column of a side each was computed over: FINAL reads it as a lookup on
    their keys (24171, 1887). A side a barrier never read pads rows it never
    kept (88998). Under `union` one barrier holds FINAL's rows alone
    (`_looked_up_beside`), as `union` FULL-joins a side back (9315, 96).
    Ones grouped coarser (`by r.tag` beside `t.w0`) leave FINAL reading a
    side's unfiltered rows (122736)."""
    computing = [
        node
        for node in group_graph.predecessors(FINAL_NODE_ID)
        if node in buckets and buckets[node].derivation != Derivation.ROWSET
    ]
    computed = {a for node in computing for a in buckets[node].primary_members}
    read = shown - computed
    grains = [set(buckets[b].grain_components) for b in barriers]
    if any(read <= grain for grain in grains):
        return True
    if _coalescing_scope(scope):
        # a window beside the barriers ranks the sides' unfiltered rows (92125)
        return set(computing) <= set(barriers) and any(
            all(other <= grain for other in grains)
            and _looked_up_beside(read - grain, grain, buckets[b], scope)
            for b, grain in zip(barriers, grains)
        )
    grains = [_with_join_peers(g, scope.scoped_join_key_groups) for g in grains]
    if any(read <= grain for grain in grains):
        return True
    grouped = set().union(*grains)
    looked_up = _rowset_names(read - grouped, scope)
    return all(
        None not in looked_up and looked_up <= buckets[b].populations for b in barriers
    ) and build_fd_determines_all(scope.environment, grouped, read)


def _looked_up_beside(
    rest: set[str], grain: set[str], bucket: GroupBucket, scope: "_PlacementScope"
) -> bool:
    """Under `union`, each column FINAL reads past one barrier's grain is a
    lookup of a side that barrier was computed over, on that side's own keys
    in it (116492): a join key determines nothing across sides (117030 reads
    `r.city` off `t.city`). Every other barrier must be keyed within its
    grain: one keyed by a looked-up column joins FINAL through that side's
    unfiltered rows (9315: `min(t.w1) by t.w1`)."""
    names = _rowset_names(rest, scope)
    return (
        None not in names
        and names <= bucket.populations
        and all(
            build_fd_determines_all(
                scope.environment,
                _of_rowset(grain, name, scope),
                _of_rowset(rest, name, scope),
            )
            for name in names
        )
    )


def _of_rowset(
    addresses: set[str], name: str | None, scope: "_PlacementScope"
) -> set[str]:
    return {a for a in addresses if _rowset_names({a}, scope) == {name}}


def _with_join_peers(columns: set[str], join_groups: dict[str, set[str]]) -> set[str]:
    """`columns` and every key joined to one of them: FINAL reads a join's
    keys as one column (5613: `r.tag` beside a barrier grouped by `t.tag`)."""
    return columns.union(*(group for group in join_groups.values() if group & columns))


def _siblings_keyed_by_rows(
    barriers: tuple[str, ...],
    shown: set[str],
    group_graph: nx.DiGraph,
    buckets: dict[str, GroupBucket],
) -> bool:
    """Every aggregate beside the barrier groups by each column the select
    shows, so its rows are the select's and the key WHERE reaches its input
    through either side; one grouped coarser (`max(r.v0) by t.w0` beside
    `r.v0`) read rows FINAL never filtered."""
    aggregates = [
        buckets[node]
        for node in group_graph.predecessors(FINAL_NODE_ID)
        if node not in barriers
        and node in buckets
        and buckets[node].derivation == Derivation.AGGREGATE
    ]
    computed = {a for bucket in aggregates for a in bucket.primary_members}
    computed |= {a for b in barriers for a in buckets[b].primary_members}
    return all(shown - computed <= bucket.grain_components for bucket in aggregates)


def _coalescing_scope(scope: "_PlacementScope") -> bool:
    return scope.scoped_join_member_addresses <= (
        scope.environment.domain_graph.coalescing_relation_members()
    )


def _null_holds_at_final(
    scope: "_PlacementScope",
    row_inputs: set[str],
    barriers: tuple[str, ...],
    buckets: dict[str, GroupBucket],
    shown: set[str],
) -> bool:
    """An atom holding on NULL reads FINAL's rows as the joined rows under a
    coalescing (`union`) relation. Under `subset`, a join key or a presence
    probe reads them too, and so does an atom over the subset side's columns:
    FINAL joins it on its key, padded only where the joined rows pad it
    (`Rowsets.subset_side_null_test_holds`). Reapplied there it costs a join,
    so it is skipped where FINAL can bring back no row the barriers rejected:
    no kept side pads it and the barriers' grain determines every shown column.
    The superset side's holds only
    where every other side's shown column comes off the filtered rows
    (`superset_side_null_test_holds`)."""
    if _coalescing_scope(scope):
        return True
    graph = scope.environment.domain_graph
    supersets = {
        a for anchors in graph.declared_subset_anchors().values() for a in anchors
    }
    # a presence probe is NULL exactly where FINAL pads its side
    if bool(row_inputs) and (
        row_inputs <= supersets | scope.scoped_join_member_addresses
        or all(is_presence_probe(a) for a in row_inputs)
    ):
        return True
    names = _rowset_names(row_inputs, scope)
    # one rowset's columns alone, on a side of the join
    sides = scope.environment.rowset_relation_keys(names) if len(names) == 1 else set()
    if sides and not sides <= supersets:
        return _pads_kept_side(
            shown, names, supersets, scope, barriers, buckets
        ) or not shown <= (_barrier_closure(barriers, buckets, scope))
    # the superset side's own columns, every other side's shown off the
    # filtered rows: FINAL pads none of its rows back (54051). Past `by *`
    # totals alone FINAL's rows are the joined rows, which never pad that side
    # (`Rowsets.superset_side_null_test_holds`, 20230).
    others = {
        a
        for a in shown - scope.scoped_join_member_addresses
        if not _rowset_names({a}, scope) <= names
    }
    return bool(sides) and (
        others <= _barrier_columns(barriers, buckets, frozenset())
        or all(_is_global(buckets[gid]) for gid in barriers)
    )


def _pads_kept_side(
    shown: set[str],
    names: set[str | None],
    supersets: set[str],
    scope: "_PlacementScope",
    barriers: tuple[str, ...],
    buckets: dict[str, GroupBucket],
) -> bool:
    """FINAL shows a column of a side the relation keeps every row of (the
    superset side of a `subset`) beside a barrier computed over the filtered
    side's rows alone: where it rejected all of a key's rows, FINAL keeps the
    kept side's row and pads the filtered one (85933: `min(r.v1)` over `r`).
    A barrier over the joined rows holds the kept side's rows already (13438)."""
    kept = {
        name
        for a in shown - scope.scoped_join_member_addresses
        if not (n := _rowset_names({a}, scope)) <= names
        and (sides := scope.environment.rowset_relation_keys(n))
        and sides <= supersets
        for name in n
        if name is not None
    }
    return any(not kept <= buckets[gid].populations for gid in barriers)


def _barrier_closure(
    barriers: tuple[str, ...], buckets: dict[str, GroupBucket], scope: "_PlacementScope"
) -> set[str]:
    """What the barriers' grain determines: every column of a group whose grain
    it holds, and each join key's other spellings. A column outside it splits a
    barrier's group, so a rejected row comes back as a row of its own (93431:
    `r.v0` beside groups by `t.w0`)."""
    held = set(_held_join_keys(_barrier_columns(barriers, buckets, frozenset()), scope))
    held |= _barrier_columns(barriers, buckets, frozenset())
    grown = True
    while grown:
        grown = False
        for bucket in buckets.values():
            members = set(bucket.primary_members)
            if set(bucket.grain_components) <= held and not members <= held:
                held |= members | _held_join_keys(members, scope)
                grown = True
    return held


def _held_join_keys(columns: set[str], scope: "_PlacementScope") -> frozenset[str]:
    """Every spelling of each join key `columns` hold one of."""
    return frozenset(
        addr
        for canonical, members in scope.scoped_join_key_groups.items()
        if (group := {canonical, *members}) & columns
        for addr in group
    )


def _rowset_names(addresses: set[str], scope: "_PlacementScope") -> set[str | None]:
    """The rowset of each address, None for one that is no handle."""
    return {scope.environment.rowset_of(a) for a in addresses}


def _shown_past_barriers(
    barriers: tuple[str, ...],
    shown: set[str],
    hosts: list[str],
    buckets: dict[str, GroupBucket],
    keys: frozenset[str],
) -> bool:
    """A shown column of a rowset no barrier computes or groups by: FINAL
    reads it off rows no barrier filtered (`r.v1` beside `max(r.v0)` by the
    join key)."""
    rows = {a for h in hosts if h in buckets for a in buckets[h].primary_members}
    return bool(shown & rows - _barrier_columns(barriers, buckets, keys))


def _keys_barriers_hold(
    barriers: tuple[str, ...], buckets: dict[str, GroupBucket], scope: "_PlacementScope"
) -> frozenset[str]:
    """The join keys some barrier holds a spelling of: past the barrier, FINAL
    reads them off its filtered rows (`r.tree_id` beside `max(t.w0) by t.w0`
    is read off `r`'s unfiltered rows)."""
    return _held_join_keys(_barrier_columns(barriers, buckets, frozenset()), scope)


def _barrier_columns(
    barriers: tuple[str, ...], buckets: dict[str, GroupBucket], keys: frozenset[str]
) -> set[str]:
    covered = set(keys)
    for gid in barriers:
        covered |= set(buckets[gid].primary_members) | set(
            buckets[gid].grain_components
        )
    return covered


def _reaches_final_past(
    barriers: tuple[str, ...], hosts: list[str], group_graph: nx.DiGraph
) -> bool:
    """Some of `hosts` no barrier feeds reaches FINAL by a path that avoids
    them all: a host a barrier feeds reads its filtered rows."""
    if FINAL_NODE_ID not in group_graph:
        return False
    rest = group_graph.subgraph(n for n in group_graph if n not in barriers)
    return any(
        not any(nx.has_path(group_graph, b, host) for b in barriers)
        and nx.has_path(rest, host, FINAL_NODE_ID)
        for host in hosts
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
    have kept before them: it reads an aggregate itself, or each aggregate's
    grain determines every value it reads."""
    args = atom.row_arguments
    return any(_crosses_outer_aggregate(c) for c in args) or all(
        decided_at_output_grain(c.address, aggregates, environment) for c in args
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
    buckets = scope.buckets
    extra: list[ConditionPlacement] = []
    earlier_atoms: list[BoolExpr] = []
    for clause in staged_conditions:
        # A scalar stage is an ordinary conjunct of the combined gate, applied
        # once at the end; only a stage that computes across rows has inputs
        # for the earlier stages to bound.
        if earlier_atoms and stage_computes_cross_row(clause):
            stage_addrs = stage_lineage_addresses(clause)
            hosts = sorted(
                gid
                for gid, b in buckets.items()
                if b.derivation in CROSS_ROW_DERIVATIONS
                and b.depth_label in NESTED_DEPTHS
                and stage_addrs & set(b.primary_members)
            )
            for host in hosts:
                feeders = sorted(
                    nx.ancestors(scope.group_graph, host) & scope.d1_root_ids
                )
                targets = feeders or [host]
                host_outputs = set(buckets[host].primary_members)
                for atom in earlier_atoms:
                    row_inputs = {c.address for c in atom.row_arguments}
                    if not row_inputs or _reads_post_merge_axis(
                        row_inputs, scope.scoped_join_member_addresses
                    ):
                        continue
                    if row_inputs & host_outputs:
                        continue
                    atom_cross_row = any(
                        concept_is_cross_row(c) for c in atom.row_arguments
                    )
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
        earlier_atoms.extend(decompose_condition(clause.conditional))
    return extra


def _boundary_of(addr: str, scope: "_PlacementScope") -> str | None:
    """The boundary `addr` is planned inside: its node's, or for an address
    the graph holds no node of, the rowset it is a handle of."""
    ca = scope.attrs_by_address.get(addr)
    return ca.boundary if ca is not None else scope.environment.rowset_of(addr)


@dataclass
class _PlacementScope:
    """What `plan_condition_placements` derives once from the group graph,
    read by each atom's placement."""

    group_graph: nx.DiGraph
    group_edges: EdgeMap
    buckets: dict[str, GroupBucket]
    mandatory_list: list[BuildConcept]
    environment: BuildEnvironment
    keyspace: Keyspace
    scoped_join_key_groups: dict[str, set[str]]
    statement_relation_addresses: frozenset[str]
    scoped_join_member_addresses: frozenset[str]
    d0_group_ids: set[str]
    d1_root_ids: set[str]
    nested_ids: set[str]
    main_lineage: set[str]
    lineage_only: nx.DiGraph
    lineage_ancestors_graph: nx.DiGraph
    host_graph: nx.DiGraph
    # what each group holds and does not compute (`ConceptSets.carried_by`)
    carried: dict[str, frozenset[str]]
    group_members: dict[str, set[str]]
    # primary members, plus the key an unnested element is merged into
    group_outputs: dict[str, set[str]]
    attrs_by_address: dict[str, ConceptAttrs]
    group_own_keys: dict[str, set[str]]
    group_relatable: dict[str, set[str]]
    pin_sealed_relatable: dict[str, set[str]]
    existence_set_producers: set[str]
    subset_sources: set[str]
    # join keys of a side the statement's `subset join`s keep every row of
    kept_side_keys: set[str]
    rowset_final_groups: set[str]
    # groups computing a value some WHERE atom reads
    condition_producers: set[str]

    def rowset_boundary_deferred(self, gid: str) -> bool:
        return len(self.rowset_final_groups) > 1 and gid in self.rowset_final_groups

    def reachable_input(self, gid: str) -> set[str]:
        return _reachable_input(
            gid,
            self.lineage_ancestors_graph,
            self.host_graph,
            self.buckets,
            self.group_members,
        )

    def reads_pin(self, row_inputs: set[str]) -> bool:
        return any(
            ca.grain_pin_anchors
            for addr in row_inputs
            if (ca := self.attrs_by_address.get(addr)) is not None
        )


def _relation_side_keys(gid: str, b: GroupBucket, scope: _PlacementScope) -> set[str]:
    """The scoped-join members `gid` is a relation side through.

    A ROWSET boundary's key handle can live in the axis bucket rather
    than its own member list, but always names the boundary's grain; a
    plain group participates through a member's key (`a.aw` keyed by
    relation member `a.aid`). Own-side identity deliberately excludes
    pseudonyms (see `group_own_keys`) and for a ROWSET boundary also
    excludes member KEYS: a handle's key resolves through the OUTER
    scoped join's canonical (the mate's address), which would swallow
    the relation and un-flag the boundary."""
    scoped_join_member_addresses = scope.scoped_join_member_addresses
    own_rowset = b.boundary
    if own_rowset is None:
        # A rowset handle a plain group emits is its own key relabelled as
        # the axis (`t as r_filtered_r_ticket`), never that side's rows:
        # owning it would put both sides in one scan. A handle declared a
        # subset of this side brings no rows of its own, so it may stay.
        members = scope.group_own_keys.get(gid, set()) | set(b.grain_components)
        return {
            addr
            for addr in members & scoped_join_member_addresses
            if _boundary_of(addr, scope) is None or addr in scope.subset_sources
        }
    members = scope.group_members.get(gid, set()) | set(b.grain_components)
    # A boundary participates through its member HANDLE even when the
    # select never demands it (`union join return_demos.demo_id =
    # c_demo` selecting only grain keys): the handle lives on this
    # boundary by rowset identity, and the completion merge still
    # null-extends these rows.
    members |= {
        addr
        for addr in scoped_join_member_addresses
        if _boundary_of(addr, scope) == own_rowset
    }
    # Own-side identity is the boundary's OWN handles only: scoped-merge
    # canonicalization relabels a collapsed handle to the OTHER side's
    # address, and that foreign canonical rides this boundary's GRAIN as
    # the axis handle. Counting it as a key swallows the relation (empty
    # mates) the same way a pseudonym would: the boundary reads as
    # self-contained and hosts a post-join predicate locally, narrowing
    # one side of a preserving relation.
    return {
        addr
        for addr in members & scoped_join_member_addresses
        if _boundary_of(addr, scope) == own_rowset
    }


def _group_in_active_relation(
    gid: str, scope: _PlacementScope, reads_pin: bool, producers: set[str]
) -> bool:
    """True when ``gid`` is one SIDE of a scoped relation whose mate lives
    in a DIFFERENT group of THIS graph, i.e. the completion merge that
    null-extends this group's rows happens above it in this query. A WHERE
    atom over such a group's outputs is a post-join predicate: hosting it
    at the group pre-filters one side of a preserving relation (an `is not
    null` intersection idiom becomes a tautology, a filtered side breaks
    the EQUAL-declaration narrowing evidence downstream, and a preserved
    anchor re-admits the filtered rows NULL-extended). A group whose
    relation mate is outside this scope (a nested arm reading one rowset)
    or INSIDE itself (a single ROOT scan covering the whole join) keeps
    local hosting; its own SELECT applies the WHERE post-join."""
    b = scope.buckets.get(gid)
    if b is None:
        return False
    # A non-ROWSET group only defers when its rows flow STRAIGHT to the
    # FINAL merge; that merge is then the relation's completion merge and
    # the atom is genuinely post-join. A group feeding any intermediate
    # consumer (a scan feeding a joined aggregation) must keep local
    # hosting: its atoms are pre-aggregation predicates, and a
    # FINAL-deferred copy would filter aggregated rows instead of input
    # rows. So are an aggregate's own, wherever its mate is hosted: FINAL
    # reapplies the atom to the merged rows, but only the aggregate's input
    # can gate what it sums (84357: `sum(t.w0) by t.tree_form` beside `r`).
    # One reading another aggregate's output reads rows gated there (5276).
    if _aggregate_over_rows(gid, scope, producers) or (
        b.derivation != Derivation.ROWSET
        and any(succ != FINAL_NODE_ID for succ in scope.group_graph.successors(gid))
    ):
        return False
    keys = _relation_side_keys(gid, b, scope)
    if not keys:
        return False
    mates: set[str] = set()
    for canonical, group in scope.scoped_join_key_groups.items():
        relation = set(group) | {canonical}
        if not (keys & relation):
            continue
        # A group only counts as a preserved SIDE of a STATEMENT-scoped
        # join: a global `merge` is an identity declaration (INNER pairing,
        # no null-extension), so pre-filtering a scan that shares a merged
        # key is sound, and required, or a rowset body's own WHERE floats
        # above its aggregate.
        if not (relation & scope.statement_relation_addresses):
            continue
        mates |= relation - keys
    mates -= keys
    if not mates:
        return False
    # an atom over the row stream alone never meets a pinned value's
    # relations, which complete inside the pin (`_pin_sealed_relatable`)
    group_relatable = (
        scope.group_relatable
        if reads_pin
        else scope.group_relatable | scope.pin_sealed_relatable
    )
    return any(
        other_gid != gid and (mates & other_relatable)
        for other_gid, other_relatable in group_relatable.items()
    )


def _never_padded_side(gid: str, scope: _PlacementScope) -> bool:
    """A relation side no join pads (a `subset join`'s superset, itself a
    subset of nothing): the joined rows are its rows, so an atom over its own
    columns filters it there, as it would a table's scan. An `equal` side is
    padded wherever the declaration does not hold."""
    b = scope.buckets.get(gid)
    keys = _relation_side_keys(gid, b, scope) if b is not None else set()
    return bool(keys) and keys <= scope.kept_side_keys


def _on_kept_side(atom: BoolExpr, row_inputs: set[str], scope: _PlacementScope) -> bool:
    """An atom over a never-padded side's own columns filters that rowset,
    which the joined rows read (`_never_padded_side`). Only a side keyed by
    the join key: a filter of a finer side's rows drops no partner, and
    FINAL reads the partner's own rows back. Not an atom holding on NULL,
    which those rows pass."""
    if not padding_disjuncts(atom) or row_inputs & scope.scoped_join_member_addresses:
        return False
    return any(
        b.derivation == Derivation.ROWSET
        and row_inputs <= set(b.primary_members)
        and _never_padded_side(gid, scope)
        and b.grain_components <= _relation_side_keys(gid, b, scope)
        for gid, b in scope.buckets.items()
    )


def _aggregate_over_rows(gid: str, scope: _PlacementScope, producers: set[str]) -> bool:
    """An aggregate whose rows no aggregate below it gates: one computing the
    atom's own inputs (84357's `min(t.w0) by t.tree_id`) or another WHERE
    atom's (128899's `sum(t.w0) by *`) gates none."""
    filter_values = producers | scope.condition_producers
    return scope.buckets[gid].derivation in _EMITS_GROUP_BY and not any(
        a in scope.buckets
        and a not in filter_values
        and scope.buckets[a].derivation in _EMITS_GROUP_BY
        for a in nx.ancestors(scope.group_graph, gid)
    )


def _condition_producers(
    conditions: list[BuildWhereClause],
    buckets: dict[str, GroupBucket],
    group_outputs: dict[str, set[str]],
) -> set[str]:
    return {
        gid
        for clause in conditions
        for atom in decompose_condition(clause.conditional)
        for gid in _producer_groups(
            {c.address for c in atom.row_arguments}, buckets, group_outputs
        )
    }


def _row_ancestors(gid: str, scope: _PlacementScope) -> set[str]:
    """The groups `gid`'s rows come through: its ancestors, less those it
    reaches only across a set it reads (`Filters.gate_on_a_set_filters_no_row`)."""
    rows = nx.DiGraph()
    rows.add_nodes_from(scope.group_graph.nodes)
    rows.add_edges_from(
        (u, v)
        for u, v in scope.group_graph.edges
        if scope.group_edges[(u, v)].kind != EdgeKind.EXISTENCE
    )
    return nx.ancestors(rows, gid)


def _barrier_placement(
    atom: BoolExpr,
    row_inputs: set[str],
    barriers: tuple[str, ...],
    dropped_hosts: list[str],
    probes: bool,
    scope: _PlacementScope,
) -> list[ConditionPlacement]:
    """An atom hosted at the grouping barriers its dropped boundary hosts
    flow through, and at FINAL too where FINAL shows rows the barriers never
    filtered."""
    buckets = scope.buckets
    group_graph = scope.group_graph
    mandatory_list = scope.mandatory_list
    # a boundary showing an output that reaches FINAL past the barrier
    # (two joined rowsets beside a `by *` total over them) brings FINAL
    # rows the barrier never filtered. FINAL reads NULL where the plan
    # padded, so only an atom rejecting NULL reapplies there.
    shown = {c.address for c in mandatory_list}
    # decided past the first barrier alone, as before its siblings were
    # hosted: reapplied at FINAL a relation key reads one side's
    # padding (767), and elsewhere it costs FINAL a join
    rejects_null = bool(padding_disjuncts(atom))
    # every rowset boundary, not only the atom's: FINAL shows `t.w0` off
    # `t`'s unfiltered rows beside `r.big = true` too. Not for a probe,
    # nor a `subset` key, which FINAL reads off one side's padding
    boundaries = dropped_hosts + [
        g
        for g in group_graph
        if g in buckets
        and g not in dropped_hosts
        and buckets[g].derivation == Derivation.ROWSET
        and not probes
        and (
            _coalescing_scope(scope)
            or not row_inputs & scope.scoped_join_member_addresses
        )
    ]
    # FINAL shows a rowset's column past every barrier: the atom must
    # reach it, holding on NULL or not (where FINAL's rows are joined)
    shown_past = _shown_past_barriers(
        barriers,
        shown,
        boundaries,
        buckets,
        _keys_barriers_hold(barriers, buckets, scope),
    ) and (
        rejects_null
        or _null_holds_at_final(scope, row_inputs, barriers, buckets, shown)
    )
    # an atom on a join key or its presence, every shown column off a
    # barrier: FINAL reads only filtered rows (re-read there, `r.k` is
    # `r`'s own key, not the joined one)
    from_barriers = (probes or row_inputs <= scope.scoped_join_member_addresses) and (
        shown <= _barrier_columns(barriers, buckets, scope.scoped_join_member_addresses)
    )
    past = (
        shown_past
        or rejects_null
        and not from_barriers
        and (
            _is_global(buckets[barriers[0]])
            and row_inputs <= scope.scoped_join_member_addresses
            and _siblings_keyed_by_rows(barriers[:1], shown, group_graph, buckets)
            or not _final_reads_unfiltered_aggregate(barriers, group_graph, buckets)
            and not _barrier_keyed_by_shown(
                barriers, shown, group_graph, buckets, scope
            )
        )
    ) and _reaches_final_past(
        barriers,
        [
            h
            for h in boundaries
            if h in buckets and shown & set(buckets[h].primary_members)
        ],
        group_graph,
    )
    return [
        ConditionPlacement(
            atom=atom,
            group_ids=(*barriers, FINAL_NODE_ID) if past else barriers,
            reason=PlacementReason.UPSTREAM_MOST,
        )
    ]


def _active_relation_hosts(
    row_inputs: set[str], candidates: list[str], scope: _PlacementScope
) -> set[str]:
    """The candidates an active preserving relation (or a deferred rowset
    boundary) rules out as hosts."""
    reads_pin = scope.reads_pin(row_inputs)
    producers = _producer_groups(row_inputs, scope.buckets, scope.group_outputs)
    own_columns = not row_inputs & scope.scoped_join_member_addresses
    return {
        gid
        for gid in candidates
        if not (own_columns and _never_padded_side(gid, scope))
        and (
            _group_in_active_relation(gid, scope, reads_pin, producers)
            or scope.rowset_boundary_deferred(gid)
        )
    }


def _relation_barriers(
    relation_candidates: list[str],
    dropped_hosts: list[str],
    row_inputs: set[str],
    scope: _PlacementScope,
) -> tuple[str, ...]:
    # A GROUP BY candidate every dropped boundary must flow THROUGH
    # to reach FINAL is where the coalesced axis last exists as a
    # raw column: routing past it makes FINAL demand the axis from
    # an aggregate that cannot group by it (`by rollup` + a
    # multi-key `subset join`: the axis columns come out ungrouped
    # and the binder rejects them). Host it there instead, a
    # pre-aggregation WHERE above the completion merge.
    row_windows = frozenset(
        g
        for g in relation_candidates
        if _window_over_rows(g, scope)
        or _ranks_past_coalesced_key(g, row_inputs, scope)
    )
    return _grouping_barrier_host(
        relation_candidates,
        dropped_hosts,
        row_inputs,
        scope.group_graph,
        scope.buckets,
        row_windows,
        _ranked_aggregates(relation_candidates, row_windows, row_inputs, scope),
    )


def _post_merge_axis_placement(
    atom: BoolExpr,
    row_inputs: set[str],
    candidates: list[str],
    relation_candidates: list[str],
    scope: _PlacementScope,
) -> tuple[list[str], list[ConditionPlacement] | None]:
    """The non-rowset candidates once boundary hosts are dropped, or the
    atom's barrier/FINAL placement where that decides it."""
    non_rowset_candidates = [
        gid
        for gid in candidates
        if buckets_derivation(scope.buckets, gid) != Derivation.ROWSET
    ]
    # A member of a scoped join whose producer is a ROWSET
    # boundary reads as the coalesced axis above the completion
    # merge; once a boundary host is off the table the surviving
    # candidates are downstream derivations of the OTHER side (a
    # derived-key group over the mate), which can neither see the
    # axis nor be pushed past their own boundary. Route straight
    # to FINAL. Same for a probe whose only hosts are
    # condition-only side branches (the mixed
    # root-member-vs-rowset-anchor shape): applying the atom there
    # filters a group FINAL never merges, silently dropping the
    # WHERE; FINAL pulls the probe's producer in as a keyed side
    # input instead.
    dropped_rowset_host = len(non_rowset_candidates) != len(candidates)
    dropped_hosts = [gid for gid in candidates if gid not in non_rowset_candidates]
    candidates = non_rowset_candidates
    # a presence probe reads one side's padding past a barrier (4920, 50292)
    probes = any(is_presence_probe(a) for a in row_inputs)
    barriers = _relation_barriers(relation_candidates, dropped_hosts, row_inputs, scope)
    # An atom spanning two boundaries (`w.wk is not null or c.ck is
    # not null`) is hostable at neither one, so every candidate can
    # leave as an active-relation host and the pool empties. Falling
    # through then lands it at FINAL, but FINAL is only "above
    # every barrier" for a ROW-shaped output. With an aggregate
    # below, a WHERE hosted above it filters post-aggregation AND
    # forces the aggregate to carry row keys it cannot group by,
    # collapsing it to the per-row grain-match formula (`count(x)`
    # -> `CASE WHEN x IS NOT NULL THEN 1 ELSE 0`) and silently
    # under-counting. The barrier group is where both probes
    # still exist as raw columns, pre-aggregation: host there.
    if (
        dropped_rowset_host
        or not candidates
        # under `union` every side pads: a candidate that is itself a
        # barrier still reads unfiltered rows past it
        or _coalescing_scope(scope)
        and not probes
        and set(candidates) <= set(barriers)
    ) and barriers:
        return candidates, _barrier_placement(
            atom, row_inputs, barriers, dropped_hosts, probes, scope
        )
    if dropped_rowset_host or (
        candidates and not any(gid in scope.main_lineage for gid in candidates)
    ):
        return candidates, [_at_final(atom, PlacementReason.FINAL_RECONVERGENCE)]
    return candidates, None


def _relation_hosts(
    atom: BoolExpr,
    row_inputs: set[str],
    candidates: list[str],
    scope: _PlacementScope,
) -> tuple[list[str], list[ConditionPlacement] | None]:
    """The candidates left once the hosts an active preserving relation (or
    a post-merge axis) rules out are dropped, or the atom's placement where
    that decides it."""
    # A presence probe's null test is only meaningful ABOVE the merge
    # that null-extends it: hosting it at the member's own rowset
    # boundary reads the probe one-sided (never NULL for `is not
    # null`, all-NULL for `is null`, so the anti-join filters the wrong
    # side). Drop boundary hosts; the atom lands at FINAL (or a ROOT
    # group, whose plan itself contains the completion merge). The
    # same applies to a scoped-join KEY-GROUP MEMBER itself: a member
    # reference reads as the coalesced group axis, which only exists
    # post-merge (`WHERE coalesce(b_store, a_store) is not null`
    # renders at the final select); filtering one boundary by its own
    # key both no-ops locally and perturbs the anchor-LEFT join shape.
    active_relation_hosts = _active_relation_hosts(row_inputs, candidates, scope)
    # A flagged NON-rowset host (a FINAL contributor that is one side
    # of an active preserving relation, such as the aligns read-back's
    # enrichment scan) leaves the pool quietly: any surviving upstream
    # host still wins (its SELECT applies the WHERE pre-merge within
    # the pipeline), and when nothing survives the tail routes the
    # atom to FINAL.
    relation_candidates = list(candidates)
    candidates = [
        gid
        for gid in candidates
        if gid not in active_relation_hosts
        or buckets_derivation(scope.buckets, gid) == Derivation.ROWSET
    ]
    if _reads_post_merge_axis(row_inputs, scope.scoped_join_member_addresses) or any(
        gid in active_relation_hosts for gid in candidates
    ):
        return _post_merge_axis_placement(
            atom, row_inputs, candidates, relation_candidates, scope
        )
    return candidates, None


def _post_aggregation_hosts(
    atom: BoolExpr,
    row_inputs: set[str],
    candidates: list[str],
    scope: _PlacementScope,
) -> tuple[list[str], list[ConditionPlacement] | None]:
    """The candidates at or below every aggregate output the atom reads, or
    FINAL where the producers' branches only reconverge there."""
    buckets = scope.buckets
    # An atom referencing an aggregate OUTPUT is a post-aggregation
    # predicate: it may only be hosted at that aggregate's producer
    # group (HAVING) or downstream of it. An upstream scan can carry
    # the address as a computable member, but hosting there re-renders
    # the aggregate inline at the HOSTING group's grain, so a `by *`
    # global gate silently becomes a per-output-grain HAVING.
    lineage_only = scope.lineage_only
    producer_gids = _post_aggregation_producers(row_inputs, buckets, lineage_only)
    if producer_gids:
        # LINEAGE-only descendants: a CONSTRAINT successor is the
        # d0 consumer the gate must sit ABOVE, not a group that
        # can evaluate the post-aggregation value.
        allowed: set[str] | None = None
        for gid in producer_gids:
            reach = {gid}
            if gid in lineage_only:
                reach |= nx.descendants(lineage_only, gid)
            allowed = reach if allowed is None else (allowed & reach)
        candidates = [gid for gid in candidates if gid in (allowed or set())]
        if not candidates:
            # The producers' branches only reconverge at FINAL. Over a
            # region domain, the producer joins nothing below it.
            return candidates, [
                _at_final(
                    atom,
                    (
                        PlacementReason.FINAL_SPAN_DOMAIN
                        if _reads_past_region_domain(row_inputs, scope)
                        else PlacementReason.FINAL_RECONVERGENCE
                    ),
                )
            ]
    return candidates, None


def _region_domain_placement(
    atom: BoolExpr,
    row_inputs: set[str],
    candidates: list[str],
    scope: _PlacementScope,
) -> ConditionPlacement:
    buckets = scope.buckets
    group_graph = scope.group_graph
    mandatory_list = scope.mandatory_list
    # an atom over aggregates BY the span (`count(return_id) by
    # item_sk = 0`) is a per-member value. Applied on the input of
    # a sibling aggregate keyed by the span it would drop the
    # member's rows there, and the domain pads the member back
    # (`count(sale_id) by item_sk`): that pair unites at FINAL. A
    # host grouped by something else (`count(customer_id) by
    # status`) still takes it on its input rows, member by member.
    # So does a ROLLUP pass keyed by the span: nothing pads a
    # member back above it, and FINAL would test its subtotal rows.
    hosts = _region_domain_grouping_hosts(
        candidates, buckets, group_graph, scope.group_edges
    )
    # an aggregate the atom's own value reads is decided before the atom
    # (`order_status` of `min(amount) by user_id`): it never filters its
    # input
    read = _lineage_closure(row_inputs, scope.environment)
    hosts = tuple(h for h in hosts if not read & set(buckets[h].primary_members))
    hosts += _window_hosts(candidates, buckets)
    if _over_aggregates_by_span(row_inputs, buckets, scope.keyspace, scope.environment):
        hosts = tuple(
            h
            for h in hosts
            if buckets[h].nulls_grouping_keys
            or not _grain_within_a_span(buckets[h], buckets)
        )
    return ConditionPlacement(
        atom=atom,
        group_ids=(
            hosts + (FINAL_NODE_ID,)
            if hosts
            and (
                _outputs_beside_hosts(hosts, buckets, mandatory_list)
                or _domain_rows_beside_hosts(
                    hosts, buckets, group_graph, mandatory_list
                )
            )
            else hosts or (FINAL_NODE_ID,)
        ),
        reason=PlacementReason.FINAL_SPAN_DOMAIN,
    )


def _disconnected_gate(
    atom: BoolExpr,
    row_inputs: set[str],
    candidates: list[str],
    scope: _PlacementScope,
) -> list[ConditionPlacement] | None:
    """FINAL for a gate only groups disconnected from rootless outputs
    produce; a typed error for one beside real datasource outputs."""
    main_lineage = scope.main_lineage
    mandatory_list = scope.mandatory_list
    # A gate whose row inputs are only producible by groups disconnected
    # from the mandatory outputs (e.g. `where x = 1` beside a rootless
    # `unnest([...])`/constant output) has no covering contributor to host
    # it: its own root group is pruned from FINAL assembly, silently
    # dropping the filter. Route it to FINAL, which cross-joins the gate's
    # scan (the FINAL merge dedups to the output grain, so the gate acts as
    # a 0/1-row EXISTS gate). Restricted to rootless outputs: a disconnected
    # filter beside a real datasource output is a missing join and already
    # raised at the connectivity pre-gate, so it never reaches here.
    if (
        mandatory_list
        and candidates
        and (
            _output_is_rootless(mandatory_list)
            or all(c.granularity == Granularity.SINGLE_ROW for c in atom.row_arguments)
        )
        and all(gid not in main_lineage for gid in candidates)
    ):
        return [_at_final(atom, PlacementReason.DISCONNECTED_GATE)]
    # A row atom whose EVERY candidate host lies outside the main
    # lineage (with real datasource outputs; the rootless case became
    # a FINAL EXISTS gate above) has no host FINAL assembly will keep:
    # the condition-only group covers no mandatory output, so it is
    # pruned and the WHERE silently vanishes (`where year = 2001` over
    # rowset outputs that never expose year). No join relates the
    # gate's rows to the outputs; rowset islanding diagnoses the same
    # shape as disconnected, so raise the same typed error.
    if (
        mandatory_list
        and candidates
        and not atom.existence_arguments
        and all(gid not in main_lineage for gid in candidates)
    ):
        input_addrs = sorted(row_inputs)
        output_addrs = sorted({c.address for c in mandatory_list})
        raise DisconnectedConceptsException(
            f"WHERE input(s) {input_addrs} cannot be related to the "
            f"query outputs {output_addrs}: no join or merge connects "
            "the filter's source to any output-producing source. Add a "
            "join/merge relating them, or select a concept from the "
            "filter's model.",
            subgraphs=[output_addrs, input_addrs],
        )
    return None


def _joined_rows_placement(
    atom: BoolExpr, row_inputs: set[str], scope: _PlacementScope
) -> list[ConditionPlacement] | None:
    host = joined_rows_group(scope.buckets)
    # a presence probe reads its side's own key, which joined rows read
    # through the padded join coalesce away (`Rowsets.presence_probe_reads_own_side`)
    probe_lost = any(is_presence_probe(a) for a in row_inputs) and (
        joined_rows_group(scope.buckets, JoinedRows.PADDED) is not None
    )
    if (
        host is not None
        and row_inputs <= scope.reachable_input(host)
        and not probe_lost
        and not _on_kept_side(atom, row_inputs, scope)
    ):
        return [ConditionPlacement(atom, (host,), PlacementReason.JOINED_ROWS)]
    return None


def _atom_candidates(
    atom: BoolExpr, row_inputs: set[str], scope: _PlacementScope
) -> list[str]:
    candidates = _candidate_groups(atom, row_inputs, scope)
    return candidates + _entity_peels_beside_row_stream(
        candidates,
        scope.buckets,
        scope.group_members,
        scope.main_lineage,
        row_inputs,
        scope.environment,
    )


def _within_producer_closures(
    atom: BoolExpr, row_inputs: set[str], candidates: list[str], scope: _PlacementScope
) -> tuple[list[str], list[ConditionPlacement] | None]:
    """The candidates inside every producer's closure, less set producers
    for a membership, or FINAL where only set producers remain."""
    closures = _producer_closures(
        row_inputs, scope.group_graph, scope.buckets, scope.group_outputs
    )
    restricted = [gid for gid in candidates if all(gid in reach for reach in closures)]
    # A self-contained membership whose ONLY hosts are membership-set
    # producers (output and set share one scan, so the set's producer is
    # the sole candidate) has nowhere neutral to land: placing it on a
    # producer is self-referential. Route to FINAL, where each set is a
    # subselect feeder. Memberships with a real consumer candidate (`x
    # in <set>` over a separate output aggregate) are untouched.
    if atom.existence_arguments and restricted:
        neutral = [g for g in restricted if g not in scope.existence_set_producers]
        if not neutral:
            return restricted, [_at_final(atom, PlacementReason.FINAL_RECONVERGENCE)]
        restricted = neutral
    return restricted, None


def _cross_grain_hosts(
    row_inputs: set[str], restricted: list[str], scope: _PlacementScope
) -> list[str] | None:
    """The hosts left for a gate over aggregates of several grains, or None
    for a gate that is not one."""
    agg_outputs = _aggregate_outputs(row_inputs, scope.buckets)
    if not _routes_to_final_for_cross_grain_aggregates(agg_outputs, scope.buckets):
        return None
    # A gate over aggregates of several grains filters the rows every
    # selected aggregate and window reads (`sum(x) by *` included): host
    # it on the row stream that joins its inputs, never on a group that
    # produces one of them. FINAL only when no such host exists.
    # a group producing a row column the atom reads beside them (the
    # `height` of `height > 3 or ...`) is the row stream itself
    producers = set(_producer_groups(agg_outputs, scope.buckets, scope.group_outputs))
    return [
        gid
        for gid in restricted
        if gid not in producers and _reads_every_producer(gid, producers, scope)
    ]


def _unbarred_hosts(
    row_inputs: set[str], restricted: list[str], scope: _PlacementScope
) -> list[str]:
    # Drop hosts sitting downstream of a d0 row-shape barrier the
    # atom's own producers don't already consume: conditions cannot be
    # pushed past row-shape changes. A cross-boundary atom (an OR of
    # two boundaries' presence probes) can end up with only such hosts;
    # its correct home is then FINAL, above every barrier.
    if not restricted:
        return restricted
    group_graph = scope.group_graph
    producer_groups = _producer_groups(row_inputs, scope.buckets, scope.group_outputs)
    consumed_barriers: set[str] = set(producer_groups)
    for producer in producer_groups:
        consumed_barriers |= nx.ancestors(group_graph, producer)
    # only a barrier the atom's rows flow through: a side input joined
    # in beside them (a `subset join`ed rowset) reshapes nothing it reads,
    # nor does a set the host reads by subselect
    return [
        gid
        for gid in restricted
        if not any(
            nx.ancestors(group_graph, barrier) & consumed_barriers
            for barrier in (scope.d0_group_ids & _row_ancestors(gid, scope))
            - consumed_barriers
        )
    ]


def _row_stream_hosts(
    row_inputs: set[str], restricted: list[str], scope: _PlacementScope
) -> list[str]:
    # a group only sets read filters their rows, not the statement's: the
    # statement's own rows host it instead (`Filters.gate_hosted_on_set_input_alone`);
    # a dimension peel holds entities, not those rows
    set_only = {
        gid
        for gid in restricted
        if feeds_only_sets(scope.group_graph, scope.group_edges, gid)
    }
    row_hosts = [
        gid
        for gid in restricted
        if not set_only or (gid not in set_only and not scope.buckets[gid].anchor_keys)
    ]
    restricted = _hosts_carrying_condition_grain(
        row_hosts or restricted, row_inputs, scope.buckets, scope.group_own_keys
    )
    return [
        gid for gid in restricted if not _boundary_feeds_where_aggregate(gid, scope)
    ]


def _elected_hosts(
    row_inputs: set[str], restricted: list[str], scope: _PlacementScope
) -> tuple[str, ...]:
    host_graph, main_lineage, nested_ids = (
        scope.host_graph,
        scope.main_lineage,
        scope.nested_ids,
    )
    chosen_groups = _choose_groups(restricted, host_graph, main_lineage)
    # A d1 scope that cannot discharge the atom cannot hand it to
    # anything else on its chain either, so the WHOLE nested pool steps
    # aside and `_upstream_most` sees the outer host it was shadowing.
    # Dropping only the filter group is not enough: the d1 aggregate
    # reading it is equally nested and equally invisible to the output
    # population. If there is no outer candidate the atom is genuinely
    # scoped and placement proceeds unchanged.
    # Elected beside an outer host, the nested copy still narrows the
    # scope's population; the outer copy alone reaches the output rows.
    outer_chosen = tuple(gid for gid in chosen_groups if gid not in nested_ids)
    if _nested_scope_swallows_atom(
        row_inputs,
        tuple(gid for gid in chosen_groups if gid in nested_ids),
        restricted,
        scope,
    ):
        outer_hosts = [gid for gid in restricted if gid not in nested_ids]
        if outer_chosen:
            chosen_groups = outer_chosen
        elif outer_hosts:
            chosen_groups = _choose_groups(outer_hosts, host_graph, main_lineage)
    return chosen_groups


def _upstream_most_placements(
    atom: BoolExpr,
    chosen_groups: tuple[str, ...],
    unbarred: list[str],
    scope: _PlacementScope,
) -> list[ConditionPlacement]:
    chosen_groups += _hosts_reading_unfiltered_rows(
        chosen_groups,
        unbarred,
        scope,
        windows=not any(atom.existence_arguments),
        atom=atom,
    )
    out = [
        ConditionPlacement(
            atom=atom,
            group_ids=chosen_groups,
            reason=PlacementReason.UPSTREAM_MOST,
        )
    ]
    if (
        scope.mandatory_list
        and (not membership_set_addresses(atom) or _final_pairs_set_gates(atom, scope))
        and _uncovered_exposing_output_contributor(chosen_groups, atom, scope)
    ):
        out.append(_at_final(atom, PlacementReason.FINAL_UNCOVERED_CONTRIBUTOR))
    return out


def _place_atom(atom: BoolExpr, scope: _PlacementScope) -> list[ConditionPlacement]:
    """Where one decomposed condition atom is injected."""
    row_inputs = {c.address for c in atom.row_arguments}
    if (placed := _joined_rows_placement(atom, row_inputs, scope)) is not None:
        return placed
    candidates = _atom_candidates(atom, row_inputs, scope)
    candidates, placed = _relation_hosts(atom, row_inputs, candidates, scope)
    if placed is not None:
        return placed
    candidates, placed = _post_aggregation_hosts(atom, row_inputs, candidates, scope)
    if placed is not None:
        return placed
    restricted, placed = _within_producer_closures(atom, row_inputs, candidates, scope)
    if placed is not None:
        return placed
    if not atom.existence_arguments and _reads_past_region_domain(row_inputs, scope):
        return [_region_domain_placement(atom, row_inputs, candidates, scope)]
    if (placed := _disconnected_gate(atom, row_inputs, candidates, scope)) is not None:
        return placed
    cross_grain = _cross_grain_hosts(row_inputs, restricted, scope)
    if cross_grain is not None:
        if not cross_grain:
            return [_at_final(atom, PlacementReason.FINAL_CROSS_GRAIN_AGGREGATE)]
        restricted = cross_grain
    unbarred = list(restricted)
    restricted = _row_stream_hosts(
        row_inputs, _unbarred_hosts(row_inputs, restricted, scope), scope
    )
    if not restricted:
        return [_at_final(atom, PlacementReason.FINAL_RECONVERGENCE)]
    chosen_groups = _elected_hosts(row_inputs, restricted, scope)
    return _upstream_most_placements(atom, chosen_groups, unbarred, scope)


def _where_aggregate_over_rowset(gid: str, scope: _PlacementScope) -> bool:
    """A WHERE aggregate reading a rowset's rows."""
    return (
        buckets_derivation(scope.buckets, gid) in _EMITS_GROUP_BY
        and gid not in scope.main_lineage
        and gid in scope.lineage_only
        and any(
            buckets_derivation(scope.buckets, pred) == Derivation.ROWSET
            for pred in nx.ancestors(scope.lineage_only, gid)
        )
    )


def _boundary_feeds_where_aggregate(gid: str, scope: _PlacementScope) -> bool:
    """A rowset boundary is one group for both phases (`partition_rowsets`),
    so the rows a WHERE aggregate reads (every row) are the rows a WHERE atom
    hosted on the boundary, or on the aggregate, would filter: the atom goes
    downstream of the aggregate."""
    if _where_aggregate_over_rowset(gid, scope):
        return True
    if buckets_derivation(scope.buckets, gid) != Derivation.ROWSET:
        return False
    return gid in scope.lineage_only and any(
        _where_aggregate_over_rowset(succ, scope)
        for succ in nx.descendants(scope.lineage_only, gid)
    )


def buckets_derivation(buckets: dict[str, GroupBucket], gid: str) -> Derivation | None:
    bucket = buckets.get(gid)
    return bucket.derivation if bucket is not None else None


def _pin_sealed_relatable(
    buckets: dict[str, GroupBucket],
    group_members: dict[str, set[str]],
    attrs_by_address: dict[str, ConceptAttrs],
    lineage_ancestors_graph: nx.DiGraph,
) -> dict[str, set[str]]:
    """A pinned value's group and the groups feeding only it complete their
    relations inside the pin and meet the select's rows on its anchors alone
    (`grain_pin`), so those anchors are all such a group relates on."""
    anchors: dict[str, set[str]] = {}
    for gid, members in group_members.items():
        pins = {
            a
            for m in members
            if (ca := attrs_by_address.get(m)) is not None
            for a in ca.grain_pin_anchors
        }
        if pins:
            anchors[gid] = pins
    changed = bool(anchors)
    while changed:
        changed = False
        for gid in buckets:
            if gid in anchors or gid not in lineage_ancestors_graph:
                continue
            succs = set(lineage_ancestors_graph.successors(gid))
            if succs and succs <= anchors.keys():
                anchors[gid] = set().union(*(anchors[s] for s in succs))
                changed = True
    return anchors


def _statement_relations(
    buckets: dict[str, GroupBucket],
    environment: BuildEnvironment,
    statement_relation_addresses: frozenset[str],
) -> frozenset[str]:
    # A GLOBAL merge whose collapsed member keeps a row-shape computed origin
    # (`merge recursive_parent into root_parent.id`) null-extends exactly like
    # a statement relation, so a side's WHERE defers past the completion merge
    # (pre-filtering the side re-admits the filtered rows null-extended
    # through the coalesce). ONLY in a row-level statement: with a grouping
    # contributor in the graph the completion merge sits BELOW the aggregate,
    # and a FINAL-deferred side WHERE would filter aggregated rows instead of
    # input rows.
    if any(b.derivation in GROUPING_DERIVATIONS for b in buckets.values()):
        return statement_relation_addresses
    return statement_relation_addresses | computed_origin_relation_members(environment)


def _groups_at_depths(
    buckets: dict[str, GroupBucket], depths: Collection[DepthLabel]
) -> set[str]:
    return {gid for gid, b in buckets.items() if b.depth_label in depths}


def _first_attrs_by_address(
    concept_attrs: dict[str, ConceptAttrs] | None,
) -> dict[str, ConceptAttrs]:
    attrs_by_address: dict[str, ConceptAttrs] = {}
    for ca in (concept_attrs or {}).values():
        attrs_by_address.setdefault(ca.address, ca)
    return attrs_by_address


def _group_keys(
    group_members: dict[str, set[str]],
    attrs_by_address: dict[str, ConceptAttrs],
    buckets: dict[str, GroupBucket],
    environment: BuildEnvironment,
) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    """Each group's own keys and the addresses it can relate on.

    Addresses a group can pair a relation on beyond its listed members: the
    KEYS of its members (a group hosting only `a.aw` still joins on a.aw's
    key `a.aid`; assembly carries it). `group_relatable` additionally folds
    in member pseudonyms (a collapsed scoped-join mate answers under the
    canonical address), safe for LOCATING a relation mate, but NOT for a
    group's own relation-side identity: a boundary key's pseudonym IS the
    other side, and counting it would swallow the whole relation (empty
    mates) and misclassify the boundary as self-contained."""
    group_own_keys: dict[str, set[str]] = {}
    group_relatable: dict[str, set[str]] = {}
    for gid, members in group_members.items():
        own = set(members)
        relatable = set(members)
        for member in members:
            member_attrs = attrs_by_address.get(member)
            if member_attrs is not None:
                own |= set(member_attrs.keys)
                relatable |= set(member_attrs.keys) | set(member_attrs.pseudonyms)
        group_own_keys[gid] = own
        # a boundary pairs on its rowset's relation keys whatever columns it
        # lists: `r`'s boundary of `r.tree_id` joins `t` on `r.species`
        group_relatable[gid] = relatable | environment.rowset_relation_keys(
            {buckets[gid].boundary}
        )
    return group_own_keys, group_relatable


def _existence_set_producers(
    conditions: list[BuildWhereClause], buckets: dict[str, GroupBucket]
) -> set[str]:
    """The groups producing the RHS set of some membership (`x in <set>`).

    A membership must never be injected on a group that produces a set: the
    set is a side-channel subselect that must stay unfiltered, and filtering
    its producer by `x in set` is self-referential (the set defines the rows
    it's filtered against -> the IN-RHS renders against a dangling CTE)."""
    all_existence_addrs: set[str] = set()
    for clause in conditions:
        for atom in decompose_condition(clause.conditional):
            all_existence_addrs |= {
                c.address for group in atom.existence_arguments for c in group
            }
    return {
        gid
        for gid, b in buckets.items()
        if all_existence_addrs & set(b.primary_members)
    }


def _rowset_final_groups(
    group_graph: nx.DiGraph, buckets: dict[str, GroupBucket]
) -> set[str]:
    """Rowset boundaries whose rows flow STRAIGHT to the FINAL merge.

    When two or more such boundaries merge there, that merge is a cross-rowset
    completion join that can null-extend a side. A derived-key subset join
    (`subset join b.oid + 1 = a.oid`) registers no scoped-join axis, so
    `_group_in_active_relation` cannot see it, yet a WHERE over such a
    boundary's output is a post-merge predicate the same way (hosting `b.amt
    is not null` inside b's boundary filters nothing pre-join, then the LEFT
    completion re-admits the row null-extended). Route it to FINAL: always
    correct, a no-op when the merge is INNER."""
    return {
        gid
        for gid, b in buckets.items()
        if b.derivation == Derivation.ROWSET
        and set(group_graph.successors(gid)) == {FINAL_NODE_ID}
    }


def _group_contents(
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs] | None,
    sets: ConceptSets | None,
) -> tuple[dict[str, set[str]], dict[str, frozenset[str]], dict[str, set[str]]]:
    """Each group's outputs, what it carries, and both together."""
    group_outputs = {
        gid: set(b.primary_members) | _merged_elements(b, concept_attrs)
        for gid, b in buckets.items()
    }
    stated = sets or ConceptSets()
    carried = {gid: stated.carried_by(gid, b) for gid, b in buckets.items()}
    group_members: dict[str, set[str]] = {
        gid: group_outputs[gid] | carried[gid] for gid in buckets
    }
    return group_outputs, carried, group_members


def _scoped_join_members(
    scoped_join_key_groups: dict[str, set[str]],
) -> frozenset[str]:
    return frozenset(
        addr
        for canonical, members in scoped_join_key_groups.items()
        for addr in (canonical, *members)
    )


def _main_lineage(
    lineage_only: nx.DiGraph,
    buckets: dict[str, GroupBucket],
    mandatory_list: list[BuildConcept],
) -> set[str]:
    if not mandatory_list:
        return set(buckets.keys())
    return main_lineage_groups(lineage_only, buckets, mandatory_list)


def _placement_scope(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    buckets: dict[str, GroupBucket],
    conditions: list[BuildWhereClause],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    keyspace: Keyspace,
    scoped_join_key_groups: dict[str, set[str]],
    concept_attrs: dict[str, ConceptAttrs] | None,
    statement_relation_addresses: frozenset[str],
    sets: ConceptSets | None,
) -> _PlacementScope:
    lineage_only = lineage_subgraph(group_graph, group_edges)
    lineage_ancestors_graph = subgraph_of_kinds(
        group_graph, group_edges, EdgeKind.LINEAGE, EdgeKind.CONSTRAINT
    )
    group_outputs, carried, group_members = _group_contents(
        buckets, concept_attrs, sets
    )
    attrs_by_address = _first_attrs_by_address(concept_attrs)
    group_own_keys, group_relatable = _group_keys(
        group_members, attrs_by_address, buckets, environment
    )
    return _PlacementScope(
        group_graph=group_graph,
        group_edges=group_edges,
        buckets=buckets,
        mandatory_list=mandatory_list,
        environment=environment,
        keyspace=keyspace,
        scoped_join_key_groups=scoped_join_key_groups,
        statement_relation_addresses=_statement_relations(
            buckets, environment, statement_relation_addresses
        ),
        scoped_join_member_addresses=_scoped_join_members(scoped_join_key_groups),
        d0_group_ids=_groups_at_depths(buckets, (DepthLabel.D0,)),
        d1_root_ids=_groups_at_depths(buckets, (DepthLabel.ROOT_D1,)),
        nested_ids=_groups_at_depths(buckets, NESTED_DEPTHS),
        main_lineage=_main_lineage(lineage_only, buckets, mandatory_list),
        lineage_only=lineage_only,
        lineage_ancestors_graph=lineage_ancestors_graph,
        host_graph=_host_election_graph(lineage_ancestors_graph, group_edges, buckets),
        carried=carried,
        group_members=group_members,
        group_outputs=group_outputs,
        attrs_by_address=attrs_by_address,
        group_own_keys=group_own_keys,
        group_relatable=group_relatable,
        pin_sealed_relatable=_pin_sealed_relatable(
            buckets, group_members, attrs_by_address, lineage_ancestors_graph
        ),
        existence_set_producers=_existence_set_producers(conditions, buckets),
        subset_sources=environment.domain_graph.subset_sources(),
        kept_side_keys=environment.domain_graph.statement_kept_side_keys(),
        rowset_final_groups=_rowset_final_groups(group_graph, buckets),
        condition_producers=_condition_producers(conditions, buckets, group_outputs),
    )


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
    _check_final_atoms_precede_aggregates(placements, mandatory_list, environment)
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


def _check_final_atoms_precede_aggregates(
    placements: list[ConditionPlacement],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
) -> None:
    """A row atom hosted only at FINAL filters the aggregates' outputs, not
    their inputs: right only when each aggregate output's grain determines what
    the atom reads. Otherwise the aggregate never saw the WHERE, a wrong answer
    no later pass can repair. An aggregate over literals alone reads no rows,
    so the FINAL gate is all a WHERE can do to it; nor does one over grain-()
    roots, which read the same single row inside any WHERE."""
    aggregates = [
        c
        for c in mandatory_list
        if _crosses_outer_aggregate(c)
        and not (literal_producible(c) or _scalar_rooted(c))
    ]
    if not aggregates:
        return
    hosted_below = {
        str(p.atom) for p in placements if set(p.group_ids) - {FINAL_NODE_ID}
    }
    for placement in placements:
        if (
            placement.group_ids != (FINAL_NODE_ID,)
            or str(placement.atom) in hosted_below
        ):
            continue
        if _atom_decided_for(placement.atom, aggregates, environment):
            continue
        undecided = sorted(
            c.address
            for c in placement.atom.row_arguments
            if not decided_at_output_grain(c.address, aggregates, environment)
        )
        raise UnresolvableQueryException(
            f"WHERE atom {placement.atom} reads {undecided} but could only "
            f"be placed after the aggregates {[c.address for c in aggregates]} "
            f"({placement.reason.value}); they would never see it."
        )


def accumulated_atoms_above(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    gid: str,
) -> list[BoolExpr]:
    """Atoms applied at any STRICT ancestor of `gid` that still hold on this
    group's rows. Threaded into the node as `preexisting_conditions` so
    nullable inference (and any later optimizer) knows which rows the parent
    already filtered, without re-emitting the same WHERE on this CTE.

    A standard grouping ancestor applies its atom to the rows it aggregates;
    the groups it emits are filtered only when the atom is decided per group
    (every row arg among the group's own columns). Otherwise a descendant that
    joins those groups back onto a row stream re-admits rows the atom
    rejects, so the atom is not preexisting for it."""
    accumulated: list[BoolExpr] = []
    for anc in nx.ancestors(group_graph, gid):
        if anc == FINAL_NODE_ID:
            continue
        anc_attrs = attrs[anc]
        collapsing = anc_attrs.derivation in GROUPING_DERIVATIONS
        columns = set(anc_attrs.members) | set(anc_attrs.grain_components)
        for atom in anc_attrs.condition_atoms:
            if collapsing and not ({c.address for c in atom.row_arguments} <= columns):
                continue
            if atom not in accumulated:
                accumulated.append(atom)
    return accumulated


def feeder_conditions_implied(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    feeder_gid: str,
    sibling_gid: str,
) -> bool:
    """Whether every row-reducing condition in the feeder's subtree (the atoms at
    it AND at its ancestors) is also applied in the grouping sibling's subtree.

    A redundant fact-rescan feeder can only be dropped in favor of a co-grain
    grouping sibling if the sibling's rows are filtered at least as much;
    otherwise dropping the feeder silently widens the row set. A feeder whose
    parent scan carries a post-aggregate condition the sibling does not apply
    must stay."""
    feeder = list(attrs[feeder_gid].condition_atoms) + accumulated_atoms_above(
        group_graph, attrs, feeder_gid
    )
    if not feeder:
        return True
    sibling = list(attrs[sibling_gid].condition_atoms) + accumulated_atoms_above(
        group_graph, attrs, sibling_gid
    )
    return all(atom in sibling for atom in feeder)
