"""Stage 2, root partition: which root columns are sourced together, and for
which reader.

`_assign_groups` leaves a scope's keyed roots in one bucket, the row stream.
`partition_root_demand` splits that demand by reader, one decision at a time.
Each decision reads the ones before it and none undoes another:

    existence   a root that only defines a semijoin set is read through the
                side channel, off the condition stage's scan
    region      a live extension region the statement asks rows of gets a
                domain, holding every member the region carries
    padded      a row stream whose keys all pair with one rowset the WHERE
                rejects padding of is not built; its entities source alone
    entity      attributes FD on a grouping key source from a scan keyed by
                it, unless a domain holds them whole
    condition   a condition stage that reads a population gets a private scan
                of its roots, beside the row stream that keeps them

Every bucket made here carries the `RootReason` that made it. The regraft's
BASIC_INPUT root is the one reason decided later, on the group graph
(`group_graph_reads._synthetic_dimension_regraft_parent`): it reads the demand
pass's inputs.
"""

from collections.abc import Sequence
from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation, Granularity
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing import plan_trace

from .constants import GROUPING_DERIVATIONS, DepthLabel, EdgeKind
from .edges import EdgeMap, edge_kind
from .keyspace_region_reads import null_rejected
from .models import ConceptAttrs, GroupBucket, RootReason
from .region_domain_base import RegionDomain
from .region_domain_streams import carry_filtered_spans, carry_region_spans
from .region_domains import decide_region_domains
from .root_condition_scans import _condition_calc_roots
from .root_partition_base import _entity_key, _peel_into_entity_bucket, _RootDemand
from .root_peel import _peel_entity_clusters


def _single_rows_apart(
    root_sets: list[set[str]], concept_attrs: dict[str, ConceptAttrs]
) -> list[set[str]]:
    """A one-row root (a stored `max(h) by *`) is its own condition scan, as in
    `partition_roots`: scanned beside keyed roots, a summary re-aggregates it
    at their keys (`max(h) by species`), and a set compares that as the
    total."""
    out: list[set[str]] = []
    for roots in root_sets:
        single = {
            n
            for n in roots
            if concept_attrs[n].granularity == Granularity.SINGLE_ROW
            and not concept_attrs[n].scan_filtered
        }
        out += [roots - single, single] if single and single != roots else [roots]
    return out


def _condition_scans(
    concept_attrs: dict[str, ConceptAttrs],
    d1_calc_roots_by_stage: dict[int | None, list[set[str]]],
) -> dict[int | None, list[GroupBucket]]:
    """ROOT buckets per stage qualifier, one per disjoint scan of that stage's
    d1-feeding roots, beside the row stream that keeps them. Only
    stage-qualified and later scans carry a discriminator. Plain-first then by
    stage, so bucket order does not depend on set iteration order."""
    scans: dict[int | None, list[GroupBucket]] = {}
    for stage, root_sets in sorted(
        d1_calc_roots_by_stage.items(), key=lambda kv: (-1 if kv[0] is None else kv[0])
    ):
        for index, d1_calc_roots in enumerate(root_sets):
            bucket = GroupBucket(
                depth_label=DepthLabel.ROOT_D1,
                derivation=Derivation.ROOT,
                grain_components=frozenset(),
                reason=RootReason.CONDITION,
            )
            parts = ([f"stage:s{stage}"] if stage is not None else []) + (
                [f"scan:{index}"] if index else []
            )
            bucket.discriminator = ":".join(parts)
            for node in sorted(d1_calc_roots):
                data = concept_attrs[node]
                bucket.add_member(data.address, node, data.depth_label)
            scans.setdefault(stage, []).append(bucket)
    return scans


def _padded_key_sets(
    buckets: dict[str, GroupBucket],
    conditions: list[BuildWhereClause],
    environment: BuildEnvironment,
) -> list[frozenset[str]]:
    """Per rowset the WHERE keeps only matched rows of, the base keys a
    declared join pairs with it. A row the rowset pads is NULL in every
    rowset column, so a null-rejected one drops it: under the WHERE each of
    these keys is the rowset's own value on every surviving row."""
    rejected = null_rejected(conditions)
    groups = [
        {canonical, *members}
        for canonical, members in environment.scoped_join_key_groups.items()
    ]
    out: list[frozenset[str]] = []
    for bucket in buckets.values():
        if (
            bucket.derivation != Derivation.ROWSET
            or bucket.label
            or not rejected & set(bucket.primary_members)
        ):
            continue
        columns = bucket.grain_components | set(bucket.primary_members)
        keys = frozenset(
            member
            for group in groups
            if group & columns
            for member in group
            if (concept := environment.concepts.get(member)) is not None
            and concept.derivation != Derivation.ROWSET
        )
        if keys:
            out.append(keys)
    return out


def _split_padded_row_streams(
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    padded_key_sets: list[frozenset[str]],
    domains: list[RegionDomain],
    concept_graph: nx.DiGraph,
    condition_arg_addresses: frozenset[str],
    environment: BuildEnvironment,
) -> None:
    """A row stream holding only keys joined to ONE rowset whose padding the
    WHERE rejects, and attributes of those keys, is never built: every row
    it adds is a padded one, and every row it matches takes its keys from
    the rowset. Each key and its attributes source from the entity's own
    scan instead: no fact tuple stream beside the rowset's aggregates.

    One rowset, since keys paired with two would lose the co-occurrence the
    stream's rows pair them by. Each key a member, since a scan without its
    key node joins back through the rowset, once per entity. No grouping
    reader, since one would count the stream's rows; no WHERE argument, since
    a filter on a peel joined back outer would NULL the attribute instead of
    dropping the row; no region domain, which decides those rows itself."""
    if not padded_key_sets or any(not d.label for d in domains):
        return
    for gid in list(buckets):
        bucket = buckets[gid]
        if (
            bucket.reason is not RootReason.ROW_STREAM
            or bucket.label
            or not bucket.primary_members
            or condition_arg_addresses & set(bucket.primary_members)
            or any(
                buckets[primary_group[succ]].derivation in GROUPING_DERIVATIONS
                for node_id in bucket.primary_node_ids
                for succ in concept_graph.successors(node_id)
                if succ in primary_group
            )
        ):
            continue
        for keys in padded_key_sets:
            assignment = {
                addr: _entity_key(addr, keys, environment)
                for addr in bucket.primary_members
            }
            if set(assignment.values()) <= set(bucket.primary_members):
                break
        else:
            continue
        for addr, node_id in zip(bucket.primary_members, bucket.primary_node_ids):
            key = assignment[addr]
            assert key is not None
            _peel_into_entity_bucket(
                buckets, primary_group, bucket, frozenset({key}), addr, node_id
            )
        del buckets[gid]


@dataclass
class RootPartition:
    """What the partition decided that the group graph's wiring reads: each
    condition stage's private scan, the roots it holds, the condition-phase
    nodes that read them, and where each demanded region's rows come from.
    `condition_feeders` maps each stage's roots to the scan that holds them."""

    condition_feeders: dict[int | None, dict[str, str]]
    condition_nodes: set[str]
    domains: list[RegionDomain]


@plan_trace.off_clock
def trace_buckets(
    title: str,
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    domains: Sequence[RegionDomain] = (),
) -> None:
    if plan_trace.active():
        plan_trace.record(
            title,
            plan_trace.BucketsStep(
                buckets={gid: plan_trace.jsonable(b) for gid, b in buckets.items()},
                primary_group=dict(primary_group),
                domains=[
                    plan_trace.RegionDomainTrace(
                        spans=sorted(d.region.spans),
                        kind=d.kind.value,
                        label=d.label,
                        carried=sorted(d.carried),
                        bucket=d.bucket.group_id if d.bucket else None,
                        note=d.note,
                    )
                    for d in domains
                ],
            ),
        )


def partition_root_demand(
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    conditions: list[BuildWhereClause],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    datasources: Sequence[BuildDatasource],
    keyspace: Keyspace,
    rollup_padded: frozenset[str],
) -> RootPartition:
    """Split each scope's root demand by reader; see the module docstring."""
    d = _RootDemand(
        buckets,
        primary_group,
        concept_graph,
        concept_edges,
        concept_attrs,
        conditions,
        mandatory_list,
        environment,
        keyspace,
        frozenset(arg.address for clause in conditions for arg in clause.row_arguments),
        frozenset(c.address for c in mandatory_list),
    )
    roots_by_stage, condition_nodes, condition_roots = _condition_calc_roots(
        d, datasources
    )
    trace_buckets(
        "existence-only roots taken off the row stream", buckets, primary_group
    )
    domains, own = _add_region_domains(d, rollup_padded)
    trace_buckets("region domains added", buckets, primary_group, domains)
    _split_padded_row_streams(
        buckets,
        primary_group,
        _padded_key_sets(buckets, conditions, environment),
        domains,
        concept_graph,
        d.condition_arg_addresses,
        environment,
    )
    trace_buckets("padded row streams split by entity", buckets, primary_group)
    _peel_entity_clusters(d, domains, condition_roots)
    trace_buckets("entity clusters peeled", buckets, primary_group)
    roots_by_stage = {
        stage: _single_rows_apart(root_sets, concept_attrs)
        for stage, root_sets in roots_by_stage.items()
    }
    scans = _add_condition_scans(buckets, concept_attrs, roots_by_stage)
    carry_filtered_spans(buckets, domains, keyspace, environment)
    carry_region_spans(
        buckets,
        own,
        keyspace,
        environment,
        _set_only_scans(scans, condition_nodes, concept_graph, concept_edges),
    )
    trace_buckets("condition scans added, spans carried", buckets, primary_group)
    return RootPartition(
        _condition_feeders(scans, roots_by_stage), condition_nodes, domains
    )


def _set_only_scans(
    scans: dict[int | None, list[GroupBucket]],
    condition_nodes: set[str],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
) -> frozenset[str]:
    """The condition scans whose roots only define semijoin sets: a set feeds
    no rows, so nothing pairs such a scan with a region's rows on its spans."""
    return frozenset(
        scan.group_id
        for stage_scans in scans.values()
        for scan in stage_scans
        if _defines_sets_only(
            scan.primary_node_ids, condition_nodes, concept_graph, concept_edges
        )
    )


def _defines_sets_only(
    roots: Sequence[str],
    condition_nodes: set[str],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
) -> bool:
    """Every edge leaving the condition subgraph `roots` feed is an existence
    edge."""
    reached = {
        succ
        for root in roots
        for succ in concept_graph.successors(root)
        if succ in condition_nodes
    }
    stack = list(reached)
    while stack:
        node = stack.pop()
        for succ in concept_graph.successors(node):
            if succ in condition_nodes:
                if succ not in reached:
                    reached.add(succ)
                    stack.append(succ)
            elif edge_kind(concept_edges, node, succ) != EdgeKind.EXISTENCE:
                return False
    return bool(reached)


def _add_region_domains(
    d: _RootDemand, rollup_padded: frozenset[str]
) -> tuple[list[RegionDomain], list[GroupBucket]]:
    """Decide the region domains and add the buckets they own."""
    domains = decide_region_domains(
        d.buckets,
        d.concept_attrs,
        d.environment,
        d.keyspace,
        d.condition_arg_addresses,
        d.conditions,
        d.mandatory_list,
        rollup_padded,
    )
    own = [r.bucket for r in domains if r.bucket is not None]
    d.buckets.update({bucket.group_id: bucket for bucket in own})
    return domains, own


def _add_condition_scans(
    buckets: dict[str, GroupBucket],
    concept_attrs: dict[str, ConceptAttrs],
    roots_by_stage: dict[int | None, list[set[str]]],
) -> dict[int | None, list[GroupBucket]]:
    scans = _condition_scans(concept_attrs, roots_by_stage)
    buckets.update(
        {scan.group_id: scan for stage_scans in scans.values() for scan in stage_scans}
    )
    return scans


def _condition_feeders(
    scans: dict[int | None, list[GroupBucket]],
    roots_by_stage: dict[int | None, list[set[str]]],
) -> dict[int | None, dict[str, str]]:
    """Per condition stage, each condition root's pristine scan bucket."""
    return {
        stage: {
            root: scan.group_id
            for scan, roots in zip(stage_scans, roots_by_stage[stage])
            for root in roots
        }
        for stage, stage_scans in scans.items()
    }
