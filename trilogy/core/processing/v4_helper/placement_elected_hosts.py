"""The hosts an atom is elected to: the elected, post-aggregation and
row-stream hosts."""

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation, Granularity
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.processing.discovery_utility import stored_scalar

from .constants import NESTED_DEPTHS
from .edges import feeds_only_sets
from .models import GroupBucket
from .placement_base import (
    _EMITS_GROUP_BY,
    ConditionPlacement,
    PlacementReason,
    _emits_group_by,
    _is_global,
    _PlacementScope,
)
from .placement_relation_hosts import _at_final, buckets_derivation
from .region_reads import restated_over_region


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


def computed_constant(concept: BuildConcept) -> bool:
    """A constant, or an expression over constants alone."""
    if concept.derivation == Derivation.CONSTANT:
        return True
    if concept.derivation != Derivation.BASIC or concept.lineage is None:
        return False
    arguments = concept.lineage.concept_arguments
    return bool(arguments) and all(computed_constant(a) for a in arguments)


def _reads_only(gid: str, addresses: set[str], scope: _PlacementScope) -> bool:
    """Every aggregate of `gid` is over one of `addresses`."""
    arguments = {
        a.address
        for m in scope.buckets[gid].primary_members
        if (concept := scope.environment.concepts.get(m)) and concept.lineage
        for a in concept.lineage.concept_arguments
        if a.address != ALL_ROWS_ADDRESS
    }
    return bool(arguments) and arguments <= addresses


def _shows_rows(scope: _PlacementScope) -> bool:
    return any(c.granularity != Granularity.SINGLE_ROW for c in scope.mandatory_list)


def _total_hosts(producers: set[str], scope: _PlacementScope) -> tuple[str, ...]:
    """A gate beside a select with no keys filters the rows its outputs
    aggregate, not the one row they make: tested after them, a gate that
    keeps nothing would drop the row an aggregate over nothing still is. The
    groups reading the gate host it when every output is read through one."""
    if not scope.mandatory_list or _shows_rows(scope):
        return ()
    # an aggregate group: a row scan would compute the gate inline over its
    # own rows, where a summary need not hold the gate's inputs
    hosts = tuple(
        sorted(
            gid
            for gid in scope.main_lineage
            if gid in scope.buckets
            and scope.buckets[gid].derivation == Derivation.AGGREGATE
            and all(scope.group_graph.has_edge(p, gid) for p in producers)
        )
    )
    reached = set(hosts).union(
        *(nx.descendants(scope.group_graph, gid) for gid in hosts)
    )
    produced = {
        m
        for gid in reached
        if gid in scope.buckets
        for m in scope.buckets[gid].primary_members
    }
    if any(
        c.address not in produced and not computed_constant(c)
        for c in scope.mandatory_list
    ):
        return ()
    # one over values another host made reads rows already gated
    held = {gid: set(scope.buckets[gid].primary_members) for gid in hosts}
    return tuple(
        gid
        for gid in hosts
        if not _reads_only(
            gid, set().union(*(m for g, m in held.items() if g != gid)), scope
        )
    )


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
    # Beside rows, a stored scalar is as global as the total an atom compares
    # it with (`pop > 3 or count(x) by * > 3`).
    values = {
        c.address
        for c in atom.row_arguments
        if not (stored_scalar(c, scope.read_only) and _shows_rows(scope))
    }
    producer_gids = _post_aggregation_producers(values, buckets, lineage_only)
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
        if not candidates and (hosts := _total_hosts(producer_gids, scope)):
            return candidates, [
                ConditionPlacement(atom, hosts, PlacementReason.UPSTREAM_MOST)
            ]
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
