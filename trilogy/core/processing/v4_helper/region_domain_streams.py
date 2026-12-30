"""Row streams and producers a region domain splits or detaches: carried-only
row streams, key aggregates apart and FINAL span producers."""

from collections.abc import Collection

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_closure
from trilogy.core.models.keyspace import Keyspace, Region

from .constants import FINAL_NODE_ID, EdgeKind
from .edges import EdgeMap, edge_kind, remove_edge
from .keyspace_entities import lineage_reads
from .models import DomainKind, GroupAttrs, GroupBucket, RootReason
from .placement_base import ConditionPlacement, PlacementReason
from .region_domain_base import RegionDomain, _pads_region, _splits_for_region


def carry_region_spans(
    buckets: dict[str, GroupBucket],
    domains: list[GroupBucket],
    keyspace: Keyspace,
    environment: BuildEnvironment,
    set_only: frozenset[str],
) -> None:
    """The region's rows join back on its spans, so every scan they pair with
    carries them.

    A span the statement never names rides the domain and every solid stream
    beside it as a hidden column.

    The condition phase's fact scan (`root_d1`) rides the span too when it
    reads something absent on the region: a WHERE over such a value beside
    dimension-only outputs (`select customer_id, name where status is null`)
    reaches FINAL as a producer of its own, and pairs with the domain only on
    the span. Without it the merge is keyless. A scan in `set_only` defines
    only sets, which feed no rows: it carries nothing."""
    for bucket in domains:
        region = keyspace.region_of(bucket.extent_spans)
        assert region is not None, bucket.extent_spans
        scope = bucket.scope
        solid = [
            b
            for b in buckets.values()
            if b.label == bucket.label
            and _splits_for_region(b)
            and _pads_region(b, region, keyspace, environment)
        ]
        for span in sorted(region.spans - set(bucket.primary_members)):
            for side in (bucket, *solid):
                _carry(side, span)
        for scan in buckets.values():
            if (
                scan.reason is not RootReason.CONDITION
                or scan.group_id in set_only
                or scan.scope != scope
                or all(keyspace.carried_on(m, region) for m in scan.primary_members)
            ):
                continue
            for span in sorted(region.spans):
                if span not in scan.primary_members:
                    _carry(scan, span)


def carry_filtered_spans(
    buckets: dict[str, GroupBucket],
    domains: list[RegionDomain],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> None:
    """The row stream holds a FILTERED region's rows, so it carries the spans
    it is elected holder of (`extent_ownership.elect_extent_owners`)."""
    for domain in domains:
        if domain.kind is not DomainKind.FILTERED:
            continue
        for bucket in buckets.values():
            if (
                bucket.label == domain.label
                and bucket.reason is RootReason.ROW_STREAM
                and _pads_region(bucket, domain.region, keyspace, environment)
            ):
                for span in sorted(domain.region.spans - set(bucket.primary_members)):
                    _carry(bucket, span)


def _carry(bucket: GroupBucket, span: str) -> None:
    if span not in bucket.carried_spans:
        bucket.carried_spans.append(span)


def split_carried_only_row_streams(
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    domains: list[RegionDomain],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> None:
    """A row-stream bucket holding a member that reads only what a region
    carries (`item_desc as d`) beside one that reads something absent there
    (`grain(order_number, item_sk)`) is split: the carried-only members get a
    bucket of their own, which `feed_region_domains_to_present_scalars` then
    sources from the domain. Kept together, the whole bucket is computed on
    the solid rows and the rename is NULL for the region's unmatched member,
    while its source `item_desc` rides the domain beside it."""
    for domain, region in [(d.bucket, d.region) for d in domains if d.bucket]:
        for gid in list(buckets):
            bucket = buckets[gid]
            if (
                bucket.derivation != Derivation.BASIC
                or bucket.label != domain.label
                or bucket.extent_spans
                or len(bucket.primary_members) < 2
            ):
                continue
            carried_only = [
                idx
                for idx, member in enumerate(bucket.primary_members)
                if _reads_only_carried(member, region, keyspace, environment)
            ]
            if not carried_only or len(carried_only) == len(bucket.primary_members):
                continue
            moved_concepts = [
                c
                for idx in carried_only
                if (c := environment.concepts.get(bucket.primary_members[idx]))
                is not None
            ]
            grain = frozenset(
                component
                for c in moved_concepts
                if c.grain
                for component in c.grain.components
            )
            split = GroupBucket(
                depth_label=bucket.depth_label,
                derivation=bucket.derivation,
                grain_components=grain or bucket.grain_components,
                label=bucket.label,
                discriminator=(
                    f"{bucket.discriminator}:reads:{'|'.join(sorted(region.spans))}"
                ),
                boundary=bucket.boundary,
            )
            for idx in carried_only:
                addr = bucket.primary_members[idx]
                node_id = bucket.primary_node_ids[idx]
                split.add_member(
                    addr, node_id, bucket.member_depths.get(addr, bucket.depth_label)
                )
                primary_group[node_id] = split.group_id
            assert split.group_id not in buckets, split.group_id
            buckets[split.group_id] = split
            bucket.drop_members(carried_only)


def _carried_arguments(
    address: str, region: Region, keyspace: Keyspace, environment: BuildEnvironment
) -> list[bool]:
    return [
        keyspace.carried_on(read, region)
        for read in lineage_reads(address, environment)
    ]


def _reads_only_carried(
    address: str, region: Region, keyspace: Keyspace, environment: BuildEnvironment
) -> bool:
    carried = _carried_arguments(address, region, keyspace, environment)
    return bool(carried) and all(carried)


def _tested_at(placements: list[ConditionPlacement], bucket: GroupBucket) -> set[str]:
    """The groups an atom reading any value of `bucket` was placed at."""
    members = set(bucket.primary_members)
    return {
        gid
        for p in placements
        if members & {a.address for a in p.atom.row_arguments}
        for gid in (*p.group_ids, *p.carried_by)
    }


def _producers(
    placements: list[ConditionPlacement],
    reason: PlacementReason,
    buckets: dict[str, GroupBucket],
) -> list[str]:
    """The groups producing a value an atom placed for `reason` tests."""
    inputs = {
        a.address
        for p in placements
        if p.reason is reason
        for a in p.atom.row_arguments
    }
    return [gid for gid, b in buckets.items() if inputs & set(b.primary_members)]


def _keep_off(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    producer: str,
    readers: Collection[str],
) -> None:
    """Drop the constraint edges from `producer` to `readers`."""
    for reader in readers:
        if edge_kind(group_edges, producer, reader) == EdgeKind.CONSTRAINT:
            remove_edge(group_graph, group_edges, producer, reader)


def detach_final_span_domain_producers(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    buckets: dict[str, GroupBucket],
    placements: list[ConditionPlacement],
) -> None:
    """An atom restated at FINAL over a region domain's rows is applied there
    only. The constraint edges from its value's producer (a condition branch)
    into the row-stream hosts below would join that branch into the solid
    stream and apply the atom there, pairing on solid keys the region's rows
    never match; without them the producer reaches FINAL as a contributor of
    its own, read off the domain, and FINAL tests every row.

    A host the domain itself feeds (an aggregate by the span, evaluated over
    the region's rows) unites them below FINAL: when the atom is placed there
    the producer stays its contributor, FINAL collapses into it, and the atom
    is applied there, on every united row before the aggregate (`count(order_id)
    by customer_id where flag = 1 or flag is null`: the padded row has no flag
    and counts 0, a rejected order is not counted). The producer constrains
    only the hosts the atom was placed at: an atom over an aggregate BY the
    span is placed at FINAL, and merged into a sibling aggregate's input it
    would drop whole items there, which the domain then pads back with the
    count read off the filtered stream."""
    for gid in _producers(placements, PlacementReason.FINAL_SPAN_DOMAIN, buckets):
        hosts = _tested_at(placements, buckets[gid])
        readers = set(group_graph.successors(gid)) - hosts - {FINAL_NODE_ID}
        _keep_off(group_graph, group_edges, gid, sorted(readers))


def detach_final_one_row_gates(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    buckets: dict[str, GroupBucket],
    placements: list[ConditionPlacement],
    keyspace: Keyspace,
) -> None:
    """A region whose rows enter the row stream has no domain, and a gate of one
    row FINAL tests (`sum(x) by * > 6`) decides nothing under the aggregates:
    it is kept off them."""
    if not any(r.has_own_rows for r in keyspace.live_regions):
        return
    for gid in _producers(placements, PlacementReason.FINAL_RECONVERGENCE, buckets):
        bucket = buckets[gid]
        if bucket.derivation != Derivation.AGGREGATE or not (
            bucket.grain_components <= {ALL_ROWS_ADDRESS}
        ):
            continue
        hosts = _tested_at(placements, bucket)
        aggregates = {
            reader
            for reader in group_graph.successors(gid)
            if reader != FINAL_NODE_ID
            and buckets[reader].derivation == Derivation.AGGREGATE
        }
        _keep_off(group_graph, group_edges, gid, sorted(aggregates - hosts))


def key_aggregates_apart(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> None:
    """An aggregate over a region domain's rows keeps apart what the select
    shows of them. Its grain is the select's, minimized: a shown value its
    grouping keys imply (`model_name` of a `tail_num`) is no grouping key.
    On a region those keys are absent on, every row then falls into one NULL
    group, which no reader pairs back to the value it shows (a count by
    `tail_num` beside a model no aircraft flies). So it also groups by that
    value's keys the region holds, unless it holds the value itself, or by the
    value where a sibling does and a fact may name none of those keys. They
    split no group where the grouping keys are present. A select showing nothing
    more of the region's rows keeps the one NULL group (`select return_id,
    count(product_id)`)."""
    contract = attrs[FINAL_NODE_ID].final_contract
    shown = contract.required_grain if contract else frozenset()
    nullable = nullable_bindings(environment)
    for gid, a in attrs.items():
        if a.derivation != Derivation.AGGREGATE:
            continue
        grain = a.grain_components - {ALL_ROWS_ADDRESS}
        ancestors = nx.ancestors(group_graph, gid)
        spans = frozenset().union(*(attrs[p].extent_spans for p in ancestors))
        if not grain or not spans or not shown - grain:
            continue
        readable = frozenset().union(
            *(attrs[p].output_concepts for p in group_graph.predecessors(gid))
        )
        implied = (strict_fd_closure(environment, grain) & readable) - grain
        beside: frozenset[str] = frozenset()
        # a fact row naming no such key (a flight of no tail) is a group too,
        # which the region's would pair as
        if grain & spans & nullable:
            beside = (implied & shown).intersection(
                frozenset().union(
                    *(
                        other.grain_components
                        for other_gid, other in attrs.items()
                        if other_gid != gid and other.derivation == Derivation.AGGREGATE
                    )
                )
            )
        keys = frozenset(
            key
            for region in keyspace.live_regions
            if region.spans & spans
            for value in shown - grain - set(a.output_concepts) - beside
            if keyspace.defined_on(value, region)
            for key in implied
            if keyspace.canonical.get(key, key)
            in region.present & keyspace.keys_of(value)
            if key not in apart_by(grain, region, keyspace, environment)
        ) - set(a.output_concepts)
        if carried := keys | beside:
            a.output_concepts = tuple(sorted({*a.output_concepts, *carried}))
            a.input_concepts = tuple(sorted({*a.input_concepts, *carried}))


def apart_by(
    grain: frozenset[str],
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> frozenset[str]:
    """What the grouping keys present on `region` tell its rows apart by."""
    present = frozenset(g for g in grain if keyspace.defined_on(g, region))
    return strict_fd_closure(environment, present)


def nullable_bindings(environment: BuildEnvironment) -> set[str]:
    """Every column some datasource may bind NULL."""
    return {
        c.address for d in environment.datasources.values() for c in d.nullable_concepts
    }
