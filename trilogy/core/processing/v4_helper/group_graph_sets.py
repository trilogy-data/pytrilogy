"""Each group's concept sets: its inputs, its stated facts and the
capability it forwards to its readers."""

from dataclasses import dataclass

from trilogy.constants import logger
from trilogy.core import graph as nx

from .constants import FINAL_NODE_ID, GROUPING_DERIVATIONS, EdgeKind
from .edges import EdgeMap, dependency_subgraph, edges_of_kind, lineage_subgraph
from .group_graph_base import Demand
from .group_graph_capability import _CapabilityPass, _forward_capability
from .group_graph_facts import _stated_facts
from .group_graph_io import _group_inputs
from .group_graph_set_records import GroupFacts, GroupIOPlan, _InputPass
from .joined_rows import joined_rows_group
from .models import ConceptAttrs, ConceptSets, GroupAttrs, GroupBucket


def _topological_dependency_order(
    group_graph: nx.DiGraph, group_edges: EdgeMap
) -> list[str] | None:
    dep_graph = dependency_subgraph(group_graph, group_edges)
    try:
        return list(nx.topological_sort(dep_graph))
    except nx.NetworkXUnfeasible:
        try:
            cycle = nx.find_cycle(dep_graph)
        except nx.NetworkXNoCycle:
            cycle = None
        logger.warning(
            "[v4] group-graph lineage cycle, skipping concept-set pass: %s",
            cycle,
        )
        return None


def _all_primary_members(attrs: dict[str, GroupAttrs]) -> set[str]:
    return {
        member
        for gid, a in attrs.items()
        if gid != FINAL_NODE_ID
        for member in a.primary_members
    }


def _mandatory_alias_addresses(
    demand: Demand, all_primary_members: set[str]
) -> set[str]:
    """A struct field demanded as the canonical key (`local.a`) is produced
    under its derivable pseudonym (`unnest_array.a`); the FINAL demand
    intersect must match those aliases so the producing group keeps the field
    as an output. Gate strictly on the canonical key having NO group of its
    own, i.e. it is only reachable through the pseudonym. A plain alias
    (`channel_out <- channel_label`) IS a group primary, so it keeps its own
    projection and must not be matched against its alias's group."""
    mandatory_alias_addresses = set(demand.output_addresses)
    for c in demand.mandatory_list:
        if c.address not in all_primary_members:
            mandatory_alias_addresses.update(c.pseudonyms)
    return mandatory_alias_addresses


def _pin_anchors(
    buckets: dict[str, GroupBucket], concept_attrs: dict[str, ConceptAttrs]
) -> dict[str, frozenset[str]]:
    return {
        gid: frozenset().union(
            *(
                concept_attrs[nid].grain_pin_anchors
                for nid in bucket.primary_node_ids
                if nid in concept_attrs
            )
        )
        for gid, bucket in buckets.items()
    }


@dataclass(frozen=True)
class _RegionDomains:
    gids: set[str]
    readers: set[str]
    solid: set[str]
    members: dict[str, set[str]]
    carried: dict[str, set[str]]


def _region_domains(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    region_join_keys: frozenset[str],
) -> _RegionDomains:
    # what a region domain carries: a solid ROOT beside it does not emit those
    # to a consumer that reads the domain (FINAL, an aggregate over the
    # region), or the scan joins the dimension for a column it never uses
    domain_gids = {gid for gid, a in attrs.items() if a.extent_spans}
    # a group that reads no domain holds the solid rows only
    domain_readers = domain_gids.union(
        *(nx.descendants(group_graph, d) for d in domain_gids)
    )
    solid = {g for g in attrs if domain_gids and g not in domain_readers}
    domain_members = {
        gid: {m for m in attrs[gid].primary_members if m not in region_join_keys}
        for gid in domain_gids
    }
    domain_carried: dict[str, set[str]] = {}
    for gid, members in domain_members.items():
        domain_carried.setdefault(attrs[gid].label, set()).update(members)
    return _RegionDomains(
        gids=domain_gids,
        readers=domain_readers,
        solid=solid,
        members=domain_members,
        carried=domain_carried,
    )


def _final_condition_args(
    attrs: dict[str, GroupAttrs], mandatory_addresses: frozenset[str]
) -> set[str]:
    final_condition_args: set[str] = set()
    for atom in attrs[FINAL_NODE_ID].condition_atoms:
        final_condition_args |= {a.address for a in atom.row_arguments}
    final_condition_args -= mandatory_addresses
    return final_condition_args


def _final_gate_grains(
    group_graph: nx.DiGraph,
    facts: dict[str, GroupFacts],
    final_condition_args: set[str],
) -> frozenset[str]:
    """The grains of the aggregates a FINAL atom reads: a region domain pairs
    with them there on what it carries (`count(order_id) by city`)."""
    return frozenset().union(
        *(
            facts[p].grain
            for p in group_graph.predecessors(FINAL_NODE_ID)
            if facts[p].derivation in GROUPING_DERIVATIONS
            and facts[p].primary & final_condition_args
        )
    )


def _primary_to_gid(facts: dict[str, GroupFacts]) -> dict[str, str]:
    primary_to_gid: dict[str, str] = {}
    for gid, fact in facts.items():
        if gid == FINAL_NODE_ID:
            continue
        for addr in fact.primary:
            primary_to_gid.setdefault(addr, gid)
    return primary_to_gid


def _existence_demand(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    facts: dict[str, GroupFacts],
) -> dict[str, set[str]]:
    """What each group must expose for an existence check another group's
    condition (or an EXISTENCE edge) reads off it."""
    primary_to_gid = _primary_to_gid(facts)
    existence_demand: dict[str, set[str]] = {gid: set() for gid in group_graph.nodes}
    for gid in group_graph.nodes:
        if gid == FINAL_NODE_ID:
            continue
        for atom in attrs[gid].condition_atoms:
            for arg_group in atom.existence_arguments or ():
                for arg in arg_group:
                    source_gid = primary_to_gid.get(arg.address)
                    if source_gid is None or source_gid == gid:
                        continue
                    existence_demand[source_gid].add(arg.address)
    for src_gid, _ in edges_of_kind(group_edges, EdgeKind.EXISTENCE):
        existence_demand[src_gid].update(attrs[src_gid].primary_members)
    return existence_demand


@dataclass(frozen=True)
class _PassBasis:
    """What both concept-set passes read: the graph, its facts and domains,
    and the plan they fill in."""

    group_graph: nx.DiGraph
    group_edges: EdgeMap
    attrs: dict[str, GroupAttrs]
    demand: Demand
    facts: dict[str, GroupFacts]
    io: GroupIOPlan
    pin_anchors: dict[str, frozenset[str]]
    domains: _RegionDomains
    region_join_keys: frozenset[str]


def _capability_pass(
    basis: _PassBasis, all_primary_members: set[str]
) -> _CapabilityPass:
    # A member some group already carries as a primary needs no re-sourcing,
    # and advertising it there only widens the scan and the merge keys with
    # equalities the fact grain already determines.
    scan_advertisable_members = [
        m for m in basis.demand.scan_relation_members if m not in all_primary_members
    ]
    return _CapabilityPass(
        demand=basis.demand,
        group_graph=basis.group_graph,
        group_edges=basis.group_edges,
        attrs=basis.attrs,
        facts=basis.facts,
        io=basis.io,
        pin_anchors=basis.pin_anchors,
        domain_readers=basis.domains.readers,
        region_join_keys=basis.region_join_keys,
        scan_advertisable_members=scan_advertisable_members,
    )


def _input_pass(
    basis: _PassBasis,
    buckets: dict[str, GroupBucket],
    mandatory_alias_addresses: set[str],
    final_condition_args: set[str],
) -> _InputPass:
    group_graph, group_edges = basis.group_graph, basis.group_edges
    attrs, facts, domains = basis.attrs, basis.facts, basis.domains
    return _InputPass(
        demand=basis.demand,
        attrs=attrs,
        domain_carried=domains.carried,
        domain_gids=domains.gids,
        domain_members=domains.members,
        existence_demand=_existence_demand(group_graph, group_edges, attrs, facts),
        facts=facts,
        final_condition_args=final_condition_args,
        final_gate_grains=_final_gate_grains(group_graph, facts, final_condition_args),
        group_edges=group_edges,
        group_graph=group_graph,
        io=basis.io,
        lineage_sub=lineage_subgraph(group_graph, group_edges),
        mandatory_alias_addresses=mandatory_alias_addresses,
        region_join_keys=basis.region_join_keys,
        solid=domains.solid,
        pin_anchors=basis.pin_anchors,
        joined_rows=joined_rows_group(attrs),
        populations={gid: b.populations for gid, b in buckets.items()},
    )


def _concept_sets(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    buckets: dict[str, GroupBucket],
    demand: Demand,
    stated: ConceptSets | None = None,
) -> ConceptSets:
    """Per-group input/output concept sets.

    The pass has three explicit pieces:
    - stable graph facts (`GroupFacts`): primary members, grain, behavior
    - forward capability: which columns each group can preserve
    - reverse demand: which outputs/inputs each group must expose

    `stated` is the statement a previous pass made, read where a group's
    columns are asked for (the FINAL spine)."""
    stated = stated or ConceptSets()
    mandatory_addresses = demand.output_addresses
    all_primary_members = _all_primary_members(attrs)
    mandatory_alias_addresses = _mandatory_alias_addresses(demand, all_primary_members)
    facts, region_join_keys = _stated_facts(
        group_graph, group_edges, attrs, buckets, demand, stated
    )
    topo = _topological_dependency_order(group_graph, group_edges)
    if topo is None:
        return ConceptSets()
    pin_anchors = _pin_anchors(buckets, demand.concept_attrs)
    io = GroupIOPlan.for_groups(group_graph)
    basis = _PassBasis(
        group_graph,
        group_edges,
        attrs,
        demand,
        facts,
        io,
        pin_anchors,
        _region_domains(group_graph, attrs, region_join_keys),
        region_join_keys,
    )
    _forward_capability(topo, _capability_pass(basis, all_primary_members))
    final_condition_args = _final_condition_args(attrs, mandatory_addresses)
    io.outputs[FINAL_NODE_ID] = set(mandatory_addresses)
    io.inputs[FINAL_NODE_ID] = set(mandatory_addresses) | final_condition_args
    ctx = _input_pass(basis, buckets, mandatory_alias_addresses, final_condition_args)
    for gid in reversed(topo):
        _group_inputs(gid, ctx)

    groups = [gid for gid in group_graph.nodes if gid != FINAL_NODE_ID]
    return ConceptSets(
        outputs={gid: frozenset(io.outputs[gid]) for gid in groups},
        inputs={gid: frozenset(io.inputs[gid]) for gid in groups},
        pin_anchors=pin_anchors,
    )
