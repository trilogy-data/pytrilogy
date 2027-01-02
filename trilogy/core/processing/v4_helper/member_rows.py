"""Which aggregates read only the rows naming a member of a key. A line naming
no supplier has no weight for `coalesce(weight, 1)` to default, so an aggregate
of it reads the lines that do (`docs/grain_pin.md`)."""

import dataclasses
from collections import defaultdict
from collections.abc import Sequence

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept, get_concept_arguments
from trilogy.core.models.build.condition_null_proofs import (
    concepts_implied_non_null,
)
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_determines_all
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFilterItem,
    BuildFunction,
    is_grain_pinned,
)
from trilogy.core.models.keyspace import Keyspace, Region
from trilogy.core.processing.node_generators.presence_probe import is_presence_probe

from .constants import ROW_SHAPE_BARRIER_DERIVATIONS
from .edges import EdgeMap, lineage_predecessors
from .extent_ownership import aggregates_nothing_on, null_on_padding
from .models import DepthLabel, GroupAttrs, GroupBucket, RootReason
from .projection import lineage_crosses_row_shape_barrier


def unfiltered(value: object) -> object:
    """What a filter keeps rows of, NULL wherever its content is."""
    lineage = value.lineage if isinstance(value, BuildConcept) else value
    return lineage.content if isinstance(lineage, BuildFilterItem) else value


def _shows(expr: object, value: object) -> bool:
    """`expr` reads `value`, by name or written out."""
    if isinstance(expr, BuildConcept):
        return (
            isinstance(value, BuildConcept) and expr.address == value.address
        ) or _shows(expr.lineage, value)
    written = value.lineage if isinstance(value, BuildConcept) else value
    return isinstance(expr, BuildFunction) and (
        expr == written or any(_shows(arg, value) for arg in expr.arguments)
    )


def fixed_by_member(
    value: object, key: str, keyspace: Keyspace, environment: BuildEnvironment
) -> bool:
    """`key`'s member fixes `value`, which reads nothing of the row's own. An
    aggregate by the key is no such value: the rows naming no member make a
    group of it (`sum(qty) by item`)."""
    reads = [value] if isinstance(value, BuildConcept) else get_concept_arguments(value)
    if any(
        r.derivation in ROW_SHAPE_BARRIER_DERIVATIONS
        or lineage_crosses_row_shape_barrier(r)
        for r in reads
    ):
        return False
    keys = keyspace.entities_of({k for read in reads for k in read.keys or ()})
    return key in keys and strict_fd_determines_all(environment, {key}, keys)


def _defaults(
    value: object,
    key: str,
    region: Region,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> bool:
    return (
        fixed_by_member(value, key, keyspace, environment)
        and not null_on_padding(value, region, keyspace, environment)
        and not (
            isinstance(value, BuildConcept)
            and (is_presence_probe(value.address) or is_grain_pinned(value))
        )
    )


def _member_key(
    aggregate: BuildConcept,
    bucket: GroupBucket,
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> str | None:
    """The key whose members alone `aggregate` reads. A group of another key
    (`by qty`) reads the default on its own rows, and one keyed on the value
    shows it."""
    grain = bucket.grain_components - {ALL_ROWS_ADDRESS}
    shown = [environment.concepts[a] for a in grain if a in environment.concepts]
    arguments = [unfiltered(arg) for arg in aggregate_arguments(aggregate)]
    values = [v for v in arguments if not any(_shows(c, v) for c in shown)]
    for key, region in keyspace.unnamed_regions.items():
        if region.is_empty and not bucket.label:
            continue
        if grain and not (
            key in keyspace.entities_of(grain)
            and strict_fd_determines_all(environment, {key}, grain)
        ):
            continue
        if any(_defaults(v, key, region, keyspace, environment) for v in values):
            return key
    return None


def split_member_aggregates(
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> None:
    """Give the aggregates of one key's members a bucket reading those rows
    alone. One the other rows add nothing to goes with them."""
    for bucket in list(buckets.values()):
        if bucket.derivation != Derivation.AGGREGATE or bucket.nulls_grouping_keys:
            continue
        by_key: dict[str | None, list[int]] = defaultdict(list)
        concepts = [environment.concepts[a] for a in bucket.primary_members]
        for i, concept in enumerate(concepts):
            by_key[_member_key(concept, bucket, keyspace, environment)].append(i)
        keys = sorted(k for k in by_key if k is not None)
        if not keys:
            continue
        rest = by_key[None]
        if all(
            aggregates_nothing_on(
                concepts[i], keyspace.unnamed_regions[keys[0]], keyspace, environment
            )
            for i in rest
        ):
            by_key[keys[0]] += rest
            rest = []
        if not rest and len(keys) == 1:
            bucket.member_key = environment.concepts[keys[0]]
            continue
        for key in keys:
            split = _part(bucket, sorted(by_key[key]), environment.concepts[key])
            buckets[split.group_id] = split
            primary_group.update(dict.fromkeys(split.primary_node_ids, split.group_id))
        if rest:
            bucket.drop_members({i for key in keys for i in by_key[key]})
        else:
            del buckets[bucket.group_id]


def _part(bucket: GroupBucket, members: list[int], key: BuildConcept) -> GroupBucket:
    return dataclasses.replace(
        bucket,
        primary_members=[bucket.primary_members[i] for i in members],
        primary_node_ids=[bucket.primary_node_ids[i] for i in members],
        member_depths=dict(bucket.member_depths),
        discriminator=":".join(
            filter(None, (bucket.discriminator, f"members:{key.address}"))
        ),
        member_key=key,
    )


def mark_member_defaults(
    group_graph: nx.DiGraph,
    attrs: dict[str, GroupAttrs],
    datasources: Sequence[BuildDatasource],
    keyspace: Keyspace,
    environment: BuildEnvironment,
) -> None:
    """Mark the groups whose default an aggregate reads. One of other rows than
    the member's takes it where a row names none (`sum(v * qty)`), and a lookup
    keyed by the member leaves it NULL there; nor does a lookup that may lack a
    member spare an aggregate of the members its test. Nor one the WHERE's own
    default (`v > 0`) would be tested in: it holds none of the rows naming no
    member, which pass."""
    readers = {
        gid: [
            attrs[reader]
            for reader in group_graph.successors(gid)
            if attrs[reader].derivation == Derivation.AGGREGATE
        ]
        for gid, group in attrs.items()
        if group.derivation == Derivation.BASIC
    }
    keys = {
        gid: _defaulted_keys(attrs[gid], keyspace, environment)
        for gid, read_by in readers.items()
        if read_by
    }
    live = {
        gid: {k for k in found if not keyspace.unnamed_regions[k].is_empty}
        for gid, found in keys.items()
    }
    tested = {
        k
        for gid, found in live.items()
        if attrs[gid].depth_label == DepthLabel.D1
        # not one an aggregate gate reads
        and any(r.depth_label != DepthLabel.D1 for r in readers[gid])
        for k in found
    }
    for gid, found in keys.items():
        group = attrs[gid]
        group.is_member_default = bool(found)
        group.default_lost_in_lookup = bool(live[gid]) and any(
            (live[gid] & tested or not _reads_whole_lookup(reader, datasources))
            # a grain the value is part of reads it off the same rows
            and reader.grain_components.isdisjoint(group.primary_members)
            for reader in readers[gid]
        )


def _defaulted_keys(
    group: GroupAttrs, keyspace: Keyspace, environment: BuildEnvironment
) -> set[str]:
    return {
        key
        for key, region in keyspace.unnamed_regions.items()
        if any(
            _defaults(environment.concepts[a], key, region, keyspace, environment)
            for a in group.primary_members
        )
    }


def _reads_whole_lookup(
    reader: GroupAttrs, datasources: Sequence[BuildDatasource]
) -> bool:
    return reader.member_key is not None and _holds_every_member(
        datasources, reader.member_key.address
    )


def drop_idle_member_tests(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    datasources: Sequence[BuildDatasource],
    environment: BuildEnvironment,
) -> None:
    """An aggregate reading its values off a lookup of every member finds them
    NULL on the other rows: it has no row to leave out."""
    for gid, group in attrs.items():
        if group.member_key is None:
            continue
        parents = lineage_predecessors(group_graph, group_edges, gid)
        # `v ? qty = 5` is NULL wherever the `v` it reads is
        if _reads_whole_lookup(group, datasources):
            parents = [
                *parents,
                *(
                    source
                    for parent in parents
                    if attrs[parent].derivation == Derivation.FILTER
                    for source in lineage_predecessors(group_graph, group_edges, parent)
                ),
            ]
        looked_up = {
            address
            for parent in parents
            if _reads_lookup(
                parent, group.member_key.address, group_graph, group_edges, attrs
            )
            for address in attrs[parent].primary_members
        }
        if looked_up and all(
            looked_up & concepts_implied_non_null(unfiltered(argument))
            for member in group.primary_members
            for argument in aggregate_arguments(environment.concepts[member])
        ):
            group.member_key = None


def aggregate_arguments(aggregate: BuildConcept) -> Sequence[object]:
    lineage = aggregate.lineage
    return (
        lineage.function.arguments if isinstance(lineage, BuildAggregateWrapper) else ()
    )


def _reads_lookup(
    gid: str,
    key: str,
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
) -> bool:
    parents = lineage_predecessors(group_graph, group_edges, gid)
    return bool(parents) and all(
        attrs[p].reason == RootReason.BASIC_INPUT and attrs[p].dim_keys == {key}
        for p in parents
    )


def _holds_every_member(datasources: Sequence[BuildDatasource], key: str) -> bool:
    return any(
        datasource.grain.components == {key}
        and column.concept.address == key
        and column.is_complete
        and not column.optional
        for datasource in datasources
        for column in datasource.columns
    )
