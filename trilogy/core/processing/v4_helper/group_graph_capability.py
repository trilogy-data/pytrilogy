"""What a group can forward: the capability each group hands its consumers."""

from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    joined_fd_closure,
    strict_fd_determines,
)

from .constants import FINAL_NODE_ID, GROUPING_DERIVATIONS
from .edges import EdgeMap
from .group_graph_base import Demand, read_row_parents
from .group_graph_set_records import GroupFacts, GroupIOPlan
from .models import ConceptAttrs, GroupAttrs


def _solid_aggregate_over_region_group(
    gid: str,
    pgid: str,
    addr: str,
    fact: GroupFacts,
    domain_readers: set[str],
    environment: BuildEnvironment,
) -> bool:
    """An aggregate a solid parent computes by a key absent on a region does
    not ride through a grouping over that region's rows: there the key's NULL
    group unites the padded rows with the value NULL ones, so the solid
    aggregate's NULL group (value NULL only) cannot be read back off it.
    FINAL sources it from its producer instead."""
    if (
        gid not in domain_readers
        or pgid in domain_readers
        or fact.derivation not in GROUPING_DERIVATIONS
        or addr in fact.grain
    ):
        return False
    concept = environment.concepts.get(addr)
    return concept is not None and concept.derivation == Derivation.AGGREGATE


@dataclass(frozen=True)
class _CapabilityPass:
    """What the forward pass reads to state which columns each group can
    preserve (`io.capability`)."""

    demand: Demand
    group_graph: nx.DiGraph
    group_edges: EdgeMap
    attrs: dict[str, GroupAttrs]
    facts: dict[str, GroupFacts]
    io: GroupIOPlan
    pin_anchors: dict[str, frozenset[str]]
    domain_readers: set[str]
    region_join_keys: frozenset[str]
    # Non-ROWSET members of authored statement relations that NO group hosts:
    # the axis vocabulary a fresh scan may advertise (`_root_capability`).
    scan_advertisable_members: list[str]


def _forward_capability(topo: list[str], cp: _CapabilityPass) -> None:
    for gid in topo:
        if gid == FINAL_NODE_ID:
            continue
        cp.io.capability[gid] = _group_capability(gid, cp)


def _group_capability(gid: str, cp: _CapabilityPass) -> set[str]:
    fact = cp.facts[gid]
    if fact.derivation == Derivation.ROOT:
        return _root_capability(gid, fact, cp)
    # a recursive walk emits its own value and the edge it walks, nothing
    # it could pass through (`gen_recursive`)
    if fact.derivation == Derivation.RECURSIVE:
        lineage_parents = cp.demand.lineage_parents
        return set(fact.primary).union(
            *(lineage_parents.get(addr, set()) for addr in fact.primary)
        )
    return _preserved_capability(gid, fact, cp)


def _root_capability(gid: str, fact: GroupFacts, cp: _CapabilityPass) -> set[str]:
    environment = cp.demand.environment
    source_grain_of = cp.demand.source_grain
    cap: set[str] = set(fact.primary)
    for addr in list(cap):
        cap.update(source_grain_of.get(addr, frozenset()))
    # A fresh scan can re-source an authored scoped-join axis member
    # its columns FD-determine (`billing_customer.sk` determines the
    # unique `billing_customer.id` a `subset join cust.cid = ...id`
    # names). Advertise it so the demand rules can elect the axis for
    # the merge; without it the address intersection fails and the
    # FINAL merge loses the authored join key. Rowset handles are
    # excluded: a scan that absorbs one would drop the rowset's
    # internal filter.
    for member in cp.scan_advertisable_members:
        if member not in cap and strict_fd_determines(environment, cap, member):
            cap.add(member)
    # a dim peel's keys identify its rows, the axis it joins back on;
    # a region's span rides the scan as the axis the region's rows do
    cap |= cp.attrs[gid].dim_keys
    cap |= set(cp.attrs[gid].carried_spans)
    return cap


def _grain_mates(fact: GroupFacts, demand: Demand) -> set[str]:
    """A grouping group's grain component that is a STATEMENT-scoped join axis
    is equally expressed by any other member of that relation; the members
    ARE the same value, each rendered on its own side. So a mate a parent
    supplies is preservable even though it isn't the group's own grain key.
    A global-merge pseudonym twin is the same story without a statement
    relation: `merge stages.stage into step` makes the two one value, so a
    group at grain {step} preserves a parent-supplied `stages.stage`."""
    grain_mates: set[str] = set()
    if fact.derivation in GROUPING_DERIVATIONS:
        for component in fact.grain:
            grain_mates |= demand.scoped_axis_mates.get(component, frozenset())
            grain_mates |= demand.pseudonym_mates.get(component, frozenset())
    return grain_mates


def _splits_the_null_group(gid: str, addr: str, cp: _CapabilityPass) -> bool:
    """A region's span its rows would be grouped by though no grouping key on
    them determines it (`d_code` of a `count(d_code) by id, d_city`): `id` does
    on the fact's rows alone, and the region's group splits per member. Nor does
    a key the domain names but its region lacks (`tail` of a model no aircraft
    is). A select showing the span has a row for each member.
    """
    fact = cp.facts[gid]
    if (
        fact.derivation != Derivation.AGGREGATE
        or addr in fact.grain
        or any(c.address == addr for c in cp.demand.mandatory_list)
    ):
        return False
    keyspace = cp.demand.keyspace
    ancestors = nx.ancestors(cp.group_graph, gid)
    spans = frozenset().union(*(cp.attrs[a].extent_spans for a in ancestors))
    # a domain is read off its dimension's scan, which may hold the rows of a
    # region sharing its spans too (the model of no aircraft beside `{tail}`)
    return any(
        addr in region.spans
        and not strict_fd_determines(
            cp.demand.environment,
            {key for key in fact.grain if keyspace.defined_on(key, region)},
            addr,
        )
        for region in keyspace.live_regions
        if region.spans & spans
    )


def _preserved_capability(gid: str, fact: GroupFacts, cp: _CapabilityPass) -> set[str]:
    demand = cp.demand
    environment = demand.environment
    cap: set[str] = set(fact.primary)
    grain_mates = _grain_mates(fact, demand)
    # a region's span riding HIDDEN on a solid fact scan (one of a ROOT's
    # `carried_spans`, `region_join_keys`) has no concept attributes of
    # its own, so the FD rule below cannot see that the fact binds it at
    # its grain; a pointwise child of that scan carries it, as the axis
    # every FINAL feeder pairs the region's rows on
    pointwise = fact.derivation not in GROUPING_DERIVATIONS
    # nothing is preserved through a set, or a condition stream `gid` skips: it
    # would compute that stream's value over its own rows
    for pgid in read_row_parents(cp.group_graph, cp.group_edges, cp.attrs, gid):
        hidden_spans = (
            set(cp.attrs[pgid].carried_spans)
            if pointwise and cp.facts[pgid].derivation == Derivation.ROOT
            else frozenset()
        )
        for addr in cp.io.capability.get(pgid, set()):
            if _solid_aggregate_over_region_group(
                gid, pgid, addr, fact, cp.domain_readers, environment
            ) or _splits_the_null_group(gid, addr, cp):
                continue
            if (
                addr in grain_mates
                or addr in hidden_spans
                # its rows are the parents' rows joined
                or cp.attrs[gid].joined_rows
                # a pinned value is evaluated on its anchors' rows
                or addr in cp.pin_anchors.get(gid, frozenset())
                or fact.behavior.can_preserve(
                    demand.concept_graph,
                    demand.concept_edges,
                    demand.concept_attrs,
                    fact.native_grain,
                    addr,
                    demand.attr_closures,
                )
                or _model_fd_preserves(
                    fact,
                    addr,
                    demand.concept_attrs,
                    cp.region_join_keys,
                    environment,
                )
            ):
                cap.add(addr)
    return cap


def _model_fd_preserves(
    fact: GroupFacts,
    address: str,
    concept_attrs: dict[str, ConceptAttrs],
    region_join_keys: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    """The model's FD, the one the join plan pairs on, carries what the
    concept-graph FD cannot see: a hop through a key the statement never names
    (`customer -> address -> state`, `item -> order`).

    A grouped stream carries anything its grain determines but a region's
    span: grouping by one makes the stream a reader of the region's rows. A
    pointwise stream carries only what has no concept node, or a span every
    fact binding it names among its keys (orders and returns both
    `~customer_id`): the stream's own fact determines it."""
    if not fact.native_grain:
        return False
    if fact.derivation in GROUPING_DERIVATIONS:
        # a grouped stream's NULL group is every row a join padded
        return address not in region_join_keys and address in joined_fd_closure(
            environment, fact.native_grain
        )
    if address in concept_attrs and address not in region_join_keys:
        return False
    return strict_fd_determines(environment, fact.native_grain, address)
