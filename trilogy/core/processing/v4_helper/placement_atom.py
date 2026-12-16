"""One WHERE atom's placement: its candidate groups, the upstream-most of
them, a region domain's own placement and the relation hosts it reads
through."""

from trilogy.core import graph as nx
from trilogy.core.enums import (
    Derivation,
    Granularity,
)
from trilogy.core.exceptions import (
    DisconnectedConceptsException,
)
from trilogy.core.models.build import (
    BoolExpr,
    BuildAggregateWrapper,
    BuildConcept,
    BuildFilterItem,
)
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.condition_utility import (
    args_holding_on_absent,
    membership_set_addresses,
    padding_disjuncts,
)
from trilogy.core.processing.discovery_utility import _output_is_rootless
from trilogy.core.processing.functional_dependency import (
    build_fd_determines_all,
    strict_fd_closure,
    strict_fd_determines_all,
)
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
)

from .constants import (
    FINAL_NODE_ID,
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
)
from .joined_rows import joined_rows_group
from .keyspace import lineage_reads
from .models import (
    GroupBucket,
    JoinedRows,
    RootReason,
    pairing_keys,
)
from .placement_base import (
    _EMITS_GROUP_BY,
    ConditionPlacement,
    PlacementReason,
    _aggregate_keys,
    _emits_group_by,
    _is_global,
    _PlacementScope,
    _producer_groups,
    _row_columns,
    _rows_filtered_by,
)
from .placement_exposing import _uncovered_exposing_output_contributor
from .placement_relation_hosts import (
    _at_final,
    _never_padded_side,
    _reads_stored_aggregate,
    _relation_hosts,
    _relation_side_keys,
    _window_over_rows,
    buckets_derivation,
)
from .region_reads import restated_over_region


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
            or (windows or _reads_stored_aggregate(gid, scope))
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
