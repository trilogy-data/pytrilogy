"""The root demand record and the entity-bucket reads the root partition's
steps share."""

from dataclasses import dataclass

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_determines
from trilogy.core.models.keyspace import Keyspace

from .constants import GROUPING_DERIVATIONS, DepthLabel
from .edges import EdgeMap
from .models import ConceptAttrs, GroupBucket, RootReason


def _finest_determining_key(
    determiners: list[str], environment: BuildEnvironment
) -> str | None:
    """Among candidate keys that all determine some member, the one determined
    by every other (the finest / most-downstream key). A dim FD by
    ``customer.id`` is also transitively FD by the fact grain that determines
    ``customer.id``; the finest key is ``customer.id``. Returns None when no
    single key is finest (the member is FD by two or more incomparable
    entities and must stay on the fact bucket, riding the aggregate keys)."""
    finest = [
        k
        for k in determiners
        if all(
            other == k or strict_fd_determines(environment, {other}, k)
            for other in determiners
        )
    ]
    return finest[0] if len(finest) == 1 else None


def _grouping_keys(buckets: dict[str, GroupBucket]) -> set[str]:
    keys: set[str] = set()
    for bucket in buckets.values():
        if bucket.derivation in GROUPING_DERIVATIONS:
            keys |= set(bucket.grain_components)
    return keys


def _entity_key(
    addr: str, keys: frozenset[str], environment: BuildEnvironment
) -> str | None:
    if addr in keys:
        return addr
    determiners = [k for k in keys if strict_fd_determines(environment, {k}, addr)]
    return _finest_determining_key(determiners, environment) if determiners else None


def _peel_into_entity_bucket(
    buckets: dict[str, GroupBucket],
    primary_group: dict[str, str],
    source: GroupBucket,
    key: frozenset[str],
    addr: str,
    node_id: str,
) -> None:
    """Move one member of `source` onto the entity scan keyed by `key`."""
    entity = GroupBucket(
        depth_label=DepthLabel.ROOT,
        derivation=Derivation.ROOT,
        grain_components=frozenset(),
        label=source.label,
        discriminator=f"dim:{'|'.join(sorted(key))}",
        dim_keys=key,
        reason=RootReason.ENTITY,
    )
    entity = buckets.setdefault(entity.group_id, entity)
    entity.add_member(addr, node_id, source.member_depths.get(addr, DepthLabel.ROOT))
    primary_group[node_id] = entity.group_id


@dataclass(frozen=True)
class _RootDemand:
    """The scope facts each root partition step reads; `buckets` and
    `primary_group` are the maps they grow."""

    buckets: dict[str, GroupBucket]
    primary_group: dict[str, str]
    concept_graph: nx.DiGraph
    concept_edges: EdgeMap
    concept_attrs: dict[str, ConceptAttrs]
    conditions: list[BuildWhereClause]
    mandatory_list: list[BuildConcept]
    environment: BuildEnvironment
    keyspace: Keyspace
    condition_arg_addresses: frozenset[str]
    output_addresses: frozenset[str]
