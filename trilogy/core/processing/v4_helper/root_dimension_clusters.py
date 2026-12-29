"""The ROOT dimension peel's clusters: which entity clusters split off the root
demand, and where each moves."""

from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import (
    build_fd_determines,
    build_fd_determines_all,
    strict_fd_determines,
)
from trilogy.core.models.build.functions import BuildFilterItem
from trilogy.core.processing.utility import walk_lineage

from .constants import GROUPING_DERIVATIONS, DepthLabel
from .models import DomainKind, GroupBucket, RootReason
from .region_domain_base import RegionDomain
from .root_partition_base import _entity_key, _grouping_keys, _peel_into_entity_bucket


def _composite_determining_grain(
    grains: list[frozenset[str]], address: str, environment: BuildEnvironment
) -> frozenset[str] | None:
    """The multi-key grouping grain that functionally determines `address`,
    when no single entity key does.

    A member can be FD by a COMPOSITE key rather than one entity (a partsupp
    measure determined by ``{part.id, supplier.id}`` and by neither alone).
    Such a member is still a dimension: it can source from its own table keyed
    by that grain and join the aggregate on both columns, instead of riding
    the fact row stream and deduping back to grain in a sibling GROUP bucket.
    Ties break to the coarsest-first deterministic pick."""
    determining = [
        grain
        for grain in grains
        if address not in grain
        and strict_fd_determines(environment, set(grain), address)
    ]
    if not determining:
        return None
    best: frozenset[str] = min(determining, key=lambda g: (len(g), sorted(g)))
    chosen = set(best)
    # Key the scan by the part of the grain the member depends on: a lookup
    # keyed by an unrelated grouping key reads the fact again to pair them.
    for key in sorted(chosen):
        rest = chosen - {key}
        if len(rest) > 1 and strict_fd_determines(environment, rest, address):
            chosen = rest
    return frozenset(chosen)


def _filter_row_keys(
    buckets: dict[str, GroupBucket],
    environment: BuildEnvironment,
    gate_grains: Iterable[frozenset[str]],
) -> set[str]:
    """The row columns a filtered value is computed on: the keys a filtered
    column is valued per, what its condition reads, and the row columns a
    derived one of them is computed from. The filter reads them off the row
    stream, so moved to a dimension scan they leave it nothing to pair on
    (`Filters.filter_keys_stay_on_its_rows`). A filtered aggregate's own group
    keys are its aggregate's, which pairs on them as any aggregate does."""
    # a filter an aggregate reads is counted there, never paired
    aggregated = {
        arg.address
        for bucket in buckets.values()
        if bucket.derivation == Derivation.AGGREGATE
        for m in bucket.primary_members
        if (c := environment.concepts.get(m)) is not None and c.lineage is not None
        for arg in c.lineage.concept_arguments
    }
    keys: set[str] = set()
    for bucket in buckets.values():
        if (
            bucket.derivation != Derivation.FILTER
            or set(bucket.primary_members) <= aggregated
        ):
            continue
        grain = set(bucket.grain_components) - set(bucket.primary_members)
        lineages = [
            c.lineage
            for m in bucket.primary_members
            if (c := environment.concepts.get(m)) is not None
            and isinstance(c.lineage, BuildFilterItem)
        ]
        read = {
            arg.address
            for lineage in lineages
            for arg in lineage.where.row_arguments
            if not arg.is_aggregate
        }
        over_aggregate = any(
            isinstance(lineage.content, BuildConcept) and lineage.content.is_aggregate
            for lineage in lineages
        )
        # a WHERE aggregate finer than those keys is re-applied on rows the
        # filter's keys do not reach: the peel's key pairs it
        finer_gate = any(
            not build_fd_determines_all(environment, grain, gate - {ALL_ROWS_ADDRESS})
            for gate in gate_grains
        )
        keys |= read - grain if over_aggregate or finer_gate else read | grain
    starts = [c for k in keys if (c := environment.concepts.get(k)) is not None]
    return keys | {
        c.address
        for c in walk_lineage(starts, lambda c: c.derivation == Derivation.BASIC)
    }


def _finer_filter_allows_dimension_key(
    key: str,
    grain: frozenset[str],
    grouping_keys: set[str],
    environment: BuildEnvironment,
) -> bool:
    """Allow a row-identity refinement, but not another independent entity."""
    other = set(grain) - {key}
    independent_keys = grouping_keys | environment.domain_graph.sole_grain_keys()
    return bool(other) and not (other & independent_keys)


def _preaggregate_filter_allows_dimension_member(
    address: str,
    key: str | None,
    grouping_buckets: list[GroupBucket],
    environment: BuildEnvironment,
    aggregate_grains: dict[str, frozenset[str]],
    rolled_grains: Sequence[frozenset[str]] = (),
) -> bool:
    """A pre-aggregate filter column peels only when the filter still drops whole
    groups after the peel: it must be FD by the entity key and that key must be a
    grouping key of every d0 grouping bucket.

    A WINDOW bucket disqualifies the peel outright. It emits one row per input
    row, so its value (rank, lag, row_number) is a function of the whole input
    POPULATION, not of a group's contents; a peeled column filters via a
    post-window entity-key semijoin, which leaves the window computed over the
    unfiltered rows.

    A WHERE aggregate mate (`aggregate_grains`) is a value of its grain, so it
    drops whole groups when every grouping grain determines that grain,
    the grains of the aggregates a summary serves on the row stream
    (`rolled_grains`) included."""
    if any(b.derivation == Derivation.WINDOW for b in grouping_buckets):
        return False
    if address in aggregate_grains:
        return all(
            build_fd_determines(environment, set(grain), component)
            for grain in [b.grain_components for b in grouping_buckets]
            + list(rolled_grains)
            for component in aggregate_grains[address]
        )
    return (
        key is not None
        and all(key in b.grain_components for b in grouping_buckets)
        and strict_fd_determines(environment, {key}, address)
    )


def _peel_skips_row_filter(
    key: str,
    d0_grouping_grains: list[frozenset[str]],
    pre_aggregate_filter_args: frozenset[str],
    aggregate_grains: dict[str, frozenset[str]],
    environment: BuildEnvironment,
) -> bool:
    """A peel keyed on no select-phase grouping key joins back only through a
    condition-phase gate on that key, whose groups never saw a filter the key
    does not determine: `tree_form` off the enrichment beside `max(h) by
    species > 0 and height > 2` keeps a species whose only tree is 2 tall, and
    beside `sum(h) by city, species <= 2` one with no such pair."""
    if any(key in grain for grain in d0_grouping_grains):
        return False
    finer = {
        component
        for grain in aggregate_grains.values()
        for component in grain - {ALL_ROWS_ADDRESS}
    }
    return any(
        not strict_fd_determines(environment, {key}, arg)
        for arg in pre_aggregate_filter_args | finer
    )


def _keep_extension_families_together(
    assignment: dict[str, frozenset[str]], domains: list[RegionDomain]
) -> None:
    """Merge the peel clusters that hold what a region domain carries, and
    leave the members in the bucket when one domain carries the whole merged
    cluster.

    Each peeled cluster sources apart and pads its own span, so two families
    hanging off different grain keys (`~product` off the fact grain, `~user` off
    `order_id`) leave no group exposing every span: ownership splits and the
    FINAL merge pairs the families' padding null-safely, inventing a
    (product, user) row. One cluster keyed by both peel keys sources them as one
    span, the shape the same select has without the aggregate.

    A cluster keyed by the region's span reads the dimension's own table and
    pads nothing, so it stays apart. Any other cluster is a solid stream beside
    the region's domain, which it can only be if it holds something absent on
    the region too: holding only what the domain carries it would read the
    span off the table it was peeled onto, not the row stream's own binding,
    and join that table a second time at FINAL. Un-peeled, the members ride
    the row stream the region's rows join back to."""
    carrying = {
        assignment[address]
        for domain in domains
        for address in assignment
        if address in domain.carried and not assignment[address] <= domain.region.spans
    }
    if not carrying:
        return
    # after the merge there is one carrying cluster, keyed by every peel key
    # the families hung off
    key = frozenset().union(*carrying)
    for address, cluster in assignment.items():
        if cluster in carrying:
            assignment[address] = key
    members = {a for a, k in assignment.items() if k == key}
    if any(
        members <= domain.carried for domain in domains if not domain.region.spans & key
    ):
        for address in members:
            del assignment[address]


def _held_by_the_row_stream(domains: list[RegionDomain], label: str) -> frozenset[str]:
    return frozenset().union(
        *(
            d.carried
            for d in domains
            if d.kind is DomainKind.FILTERED and d.label == label
        )
    )


def _domain_holding(
    key: frozenset[str],
    node_ids: list[str],
    members: list[str],
    label: str,
    domains: list[RegionDomain],
    concept_graph: nx.DiGraph,
    primary_group: dict[str, str],
) -> GroupBucket | None:
    """The region domain a cluster is the rows of again: keyed by the region's
    span, every member carried there, and read by nothing but FINAL, which
    reads the domain. A cluster with a reader is peeled all the same: it is
    that reader's SOLID-side provider (`tier` under `tier_amount`, INNER on
    the fact), which the padded domain is not."""
    read = any(
        succ not in node_ids and primary_group.get(succ) is not None
        for node_id in node_ids
        for succ in concept_graph.successors(node_id)
    )
    if read:
        return None
    return next(
        (
            domain.bucket
            for domain in domains
            if domain.bucket is not None
            and domain.label == label
            and domain.bucket.derivation == Derivation.ROOT
            and key <= domain.region.spans
            and set(members) <= domain.carried
        ),
        None,
    )


def _peels_a_cluster(
    key: frozenset[str], members: set[str], environment: BuildEnvironment
) -> bool:
    """`key` determines some other member of the bucket, but not all of them."""
    determined = sum(
        strict_fd_determines(environment, set(key), other) for other in members - key
    )
    return 0 < determined < len(members - key)


@dataclass(frozen=True)
class _PeelFacts:
    """What every ROW_STREAM bucket's peel reads: the query's grouping keys,
    its d0 grouping buckets and their grains, and the filter facts that keep a
    member on the fact rows."""

    environment: BuildEnvironment
    output_addresses: frozenset[str]
    pre_aggregate_filter_args: frozenset[str]
    pre_aggregate_atom_mates: dict[str, frozenset[str]]
    post_aggregate_args: frozenset[str]
    aggregate_grains: dict[str, frozenset[str]]
    finer_filter_grains: frozenset[frozenset[str]]
    select_sets: bool
    grouping_keys: set[str]
    d0_grouping_buckets: list[GroupBucket]
    d0_grouping_grains: list[frozenset[str]]
    filter_keys: set[str]


def _entity_candidates(facts: _PeelFacts, member_addrs: set[str]) -> list[str]:
    """Candidate entity keys: a member that is a downstream grouping key (so a
    FINAL join column exists) and functionally determines another member,
    but not every other member: that key is the bucket's own row key (the
    fact's `id` determining its FK columns), and a peel keyed by it reads
    the same table again beside nothing at a coarser grain.
    Exclude a key a finer-grain filter needs at fact grain: peeling it to
    a single-key dim scan strands that filter (unplaceable condition)."""
    potential_candidates = [
        addr
        for addr in member_addrs
        if addr in facts.grouping_keys
        and _peels_a_cluster(frozenset({addr}), member_addrs, facts.environment)
    ]
    return [
        addr
        for addr in potential_candidates
        if not any(
            addr in grain
            and not _finer_filter_allows_dimension_key(
                addr, grain, facts.grouping_keys, facts.environment
            )
            for grain in facts.finer_filter_grains
        )
    ]


def _composite_dim_grains(
    facts: _PeelFacts, member_addrs: set[str]
) -> list[frozenset[str]]:
    """Composite dim keys: a downstream d0 grouping grain whose components all
    live in this bucket. Members FD by the whole grain but by no single
    entity peel onto it. The same bound as `_entity_candidates`: a grain that
    determines every other member is the bucket's own row key. d0 only: keyed
    by a condition-phase aggregate's composite grain, the peel reaches FINAL
    beside the row stream the WHERE filters and both are built."""
    return [
        grain
        for grain in facts.d0_grouping_grains
        if len(grain) > 1
        and grain <= member_addrs
        and _peels_a_cluster(grain, member_addrs, facts.environment)
    ]


def _peel_key(
    facts: _PeelFacts,
    addr: str,
    candidates: list[str],
    composite_grains: list[frozenset[str]],
    rolled_grains: list[frozenset[str]],
) -> frozenset[str] | None:
    """The dim key a non-candidate member peels onto, if any."""
    environment = facts.environment
    # Peel a SELECTED dimension column, OR a post-aggregate-only arg: a
    # filter-only HAVING arg (peeled only beside an output of its
    # cluster) or a dim attribute an output BASIC reads beside
    # aggregate outputs. Both are consumed at post-aggregate grain, so
    # sourcing them at the dim scan joined on the entity key is
    # faithful. A filter-only PRE-aggregate arg is NOT
    # peeled (`pre_aggregate_filter_args` gate below): its WHERE must
    # narrow the fact rows feeding the aggregate, not a post-join dim.
    if addr not in facts.output_addresses and addr not in facts.post_aggregate_args:
        return None
    # A peeled filter-only arg applies as a FINAL entity-key semijoin.
    # That is faithful only when the filter drops WHOLE groups of every
    # output-lineage (d0) grouping bucket, i.e. each grain FD-determines
    # the column. A coarser-grain aggregate needs the filter on its fact
    # input rows; peeling silently drops it from the d0 row stream
    # (dual-scope: outputs recompute over admitted rows). d1 population
    # buckets are exempt; the WHERE never narrows them.
    if addr not in facts.output_addresses and not all(
        grain and strict_fd_determines(environment, grain, addr)
        for grain in facts.d0_grouping_grains
    ):
        return None
    # Never peel a member that is itself a grouping key of some aggregate:
    # it is a grouping DIMENSION the query re-aggregates over, not a
    # passthrough. It must stay at fact grain for that GROUP BY; routing
    # it to a standalone dim scan joined on the entity id breaks the
    # regroup (cross-join fan-out).
    if addr in facts.grouping_keys or addr in facts.filter_keys:
        return None
    # Never peel a pre-aggregate filter column: its WHERE must stay on the
    # fact rows feeding the aggregate, but a peeled column carries its
    # filter to a post-aggregate dim join.
    finest = _entity_key(addr, frozenset(candidates), environment)
    # a set the select reads is a subselect over the kept rows: no
    # join on the peel's key reaches it (`Filters.peel_skips_a_set`)
    if addr in facts.pre_aggregate_filter_args and facts.select_sets:
        return None
    if addr in facts.pre_aggregate_filter_args and not all(
        _preaggregate_filter_allows_dimension_member(
            mate,
            finest,
            facts.d0_grouping_buckets,
            environment,
            facts.aggregate_grains,
            rolled_grains,
        )
        for mate in facts.pre_aggregate_atom_mates.get(addr, {addr})
    ):
        return None
    if finest is not None:
        if _peel_skips_row_filter(
            finest,
            facts.d0_grouping_grains,
            facts.pre_aggregate_filter_args,
            facts.aggregate_grains,
            environment,
        ):
            return None
        return frozenset({finest})
    return _composite_determining_grain(composite_grains, addr, environment)


def _peel_assignment(
    facts: _PeelFacts,
    bucket: GroupBucket,
    member_addrs: set[str],
    candidates: list[str],
    composite_grains: list[frozenset[str]],
    condition_roots: set[str],
) -> dict[str, frozenset[str]]:
    """Each member that peels, by the dim key it peels onto."""
    rolled_grains = [
        frozenset(c.grain.components)
        for addr in member_addrs
        if (c := facts.environment.concepts.get(addr)) is not None
        and c.derivation == Derivation.AGGREGATE
        and c.grain is not None
    ]
    # a condition stage's scan is sourced beside the row stream that
    # keeps its roots: a host reading one reads it off the row stream
    condition_held = {
        addr
        for addr, node in zip(bucket.primary_members, bucket.primary_node_ids)
        if node in condition_roots
    }
    assignment: dict[str, frozenset[str]] = {}
    for addr in member_addrs:
        if addr in candidates or addr in condition_held:
            continue
        key = _peel_key(facts, addr, candidates, composite_grains, rolled_grains)
        if key is not None:
            assignment[addr] = key
    return assignment


def _move_clusters(
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    bucket: GroupBucket,
    assignment: dict[str, frozenset[str]],
    output_addresses: frozenset[str],
    domains: list[RegionDomain],
    concept_graph: nx.DiGraph,
) -> None:
    """Move each assigned cluster to the region domain holding it, or peel it
    into its own entity bucket."""
    clusters: dict[frozenset[str], list[int]] = defaultdict(list)
    for idx, addr in enumerate(bucket.primary_members):
        if addr in assignment:
            clusters[assignment[addr]].append(idx)
    moved: set[int] = set()
    for key, indices in clusters.items():
        node_ids = [bucket.primary_node_ids[idx] for idx in indices]
        members = [bucket.primary_members[idx] for idx in indices]
        # a filter's arguments alone: no output reads the scan, so
        # nothing joins it back to the rows it filters
        if not output_addresses & set(members):
            continue
        domain = _domain_holding(
            key,
            node_ids,
            members,
            bucket.label,
            domains,
            concept_graph,
            primary_group,
        )
        if domain is not None:
            for node_id in node_ids:
                primary_group[node_id] = domain.group_id
            moved.update(indices)
            continue
        for idx in indices:
            _peel_into_entity_bucket(
                buckets,
                primary_group,
                bucket,
                key,
                bucket.primary_members[idx],
                bucket.primary_node_ids[idx],
            )
            moved.add(idx)
    bucket.drop_members(moved)


def _split_root_dimension_clusters(
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    environment: BuildEnvironment,
    output_addresses: frozenset[str],
    pre_aggregate_filter_args: frozenset[str],
    pre_aggregate_atom_mates: dict[str, frozenset[str]],
    post_aggregate_args: frozenset[str],
    aggregate_grains: dict[str, frozenset[str]],
    finer_filter_grains: frozenset[frozenset[str]],
    domains: list[RegionDomain],
    concept_graph: nx.DiGraph,
    condition_roots: set[str],
    select_sets: bool = False,
) -> None:
    """Peel single-entity FD dimension clusters out of a keyed ROOT bucket into
    their own ``grp:root:root:dim:<entity_key>`` ROOT buckets, so wide dims
    source from their own tables keyed by the entity instead of re-rooting on
    the fact and deduping back.

    A cluster peels onto a key that is also a grouping key at any depth (a
    condition-phase aggregate's grain is the axis its twin merges into FINAL
    on), or onto a composite d0 grouping grain. A member FD by two
    incomparable entities co-occurs only through the fact and stays put. A
    region domain holding a cluster whole takes it (`_domain_holding`).

    FD is resolved against the full build environment, so a chain through an
    FK the query never names is visible; constants are never dim members."""
    grouping_keys = _grouping_keys(buckets)
    if not grouping_keys:
        return
    d0_grouping_buckets = [
        bucket
        for bucket in buckets.values()
        if bucket.derivation in GROUPING_DERIVATIONS
        and bucket.depth_label == DepthLabel.D0
    ]
    facts = _PeelFacts(
        environment,
        output_addresses,
        pre_aggregate_filter_args,
        pre_aggregate_atom_mates,
        post_aggregate_args,
        aggregate_grains,
        finer_filter_grains,
        select_sets,
        grouping_keys,
        d0_grouping_buckets,
        [bucket.grain_components for bucket in d0_grouping_buckets],
        _filter_row_keys(buckets, environment, aggregate_grains.values()),
    )
    for gid in list(buckets):
        bucket = buckets[gid]
        if bucket.reason is not RootReason.ROW_STREAM:
            continue
        member_addrs = set(bucket.primary_members)
        candidates = _entity_candidates(facts, member_addrs)
        composite_grains = _composite_dim_grains(facts, member_addrs)
        if not candidates and not composite_grains:
            continue
        assignment = _peel_assignment(
            facts, bucket, member_addrs, candidates, composite_grains, condition_roots
        )
        # the row stream holds a filtered region's rows: a member peeled off it
        # takes the filter along and leaves the region's rejected rows behind
        for address in _held_by_the_row_stream(domains, bucket.label):
            assignment.pop(address, None)
        if not assignment:
            continue
        _keep_extension_families_together(
            assignment, [d for d in domains if d.label == bucket.label]
        )
        _move_clusters(
            buckets,
            primary_group,
            bucket,
            assignment,
            output_addresses,
            domains,
            concept_graph,
        )
