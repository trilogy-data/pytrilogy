"""The entity keys a group reads, by address, grouping and grain pin."""

from __future__ import annotations

from trilogy.core.enums import Derivation, FunctionType, Purpose
from trilogy.core.graph_models import ScopeDatasources
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import BuildAggregateWrapper, BuildFunction
from trilogy.core.processing.join_key_groups import axis_member_keys

from .keyspace_facts import scope_facts

_Declared = tuple[Purpose, Derivation, frozenset[str]]


def _entity_keys(
    address: str,
    declared: dict[str, _Declared],
    identifying: frozenset[str],
    environment: BuildEnvironment,
    visited: set[str] | None = None,
) -> frozenset[str]:
    """The entity keys a concept is a function of. A key is its own entity,
    whatever tables bind it (`customer_id` bound on `orders`). So is a property
    that identifies the rows of some source (`region`, the grain of
    `region_dim`). Anything else lives on its keys' entities: an aggregate `by
    status` is keyed on the order. A BASIC is a function of what it READS
    (`orbit_code <- upper(category)`), not of its declared keys: over an
    aggregate those still name the aggregate's argument (`coalesce(sum(amount),
    0)` lists `order_id`), which the aggregate is evaluated OVER, not on.

    A rowset key stays its OWN entity: the rowset is a row source, and stores
    no order references are not rows of `select even_orders.store_id`.

    The answer is every entity reachable from `address`, so each address is
    expanded once per walk (`visited`): a per-path walk is exponential where
    the keys cross-reference (a rollup aggregate keyed on its every `by`)."""
    known = declared.get(address)
    if known is None:
        concept = environment.concepts.get(address)
        if concept is None:
            return frozenset()
        known = (concept.purpose, concept.derivation, frozenset(concept.keys or ()))
    purpose, derivation, keys = known
    own_entity = purpose == Purpose.KEY and derivation != Derivation.BASIC
    if own_entity or address in identifying:
        return frozenset({address})
    if derivation == Derivation.BASIC:
        # a select-row expression is keyed on the anchors it was pinned to
        keys = (
            _grain_pin_addresses(address, environment)
            or lineage_reads(address, environment)
            or keys
        )
    elif derivation == Derivation.AGGREGATE and not keys:
        # a ROLLUP aggregate declares no keys; it is still evaluated by its `by`
        keys = _grouping_addresses(address, environment)
    elif derivation == Derivation.GROUP_TO:
        # `group(status) by customer_id` pairs the customer's domain with the
        # statuses it has: a row of the customer, NULL-valued where it has none
        keys = _group_to_addresses(address, environment) or keys
    keys = frozenset(keys) | axis_member_keys(address, environment)
    if visited is None:
        visited = set()
    visited.add(address)
    out: set[str] = set()
    for k in keys:
        if k not in visited:
            out |= _entity_keys(k, declared, identifying, environment, visited)
    return frozenset(out)


def entity_keys(
    address: str, environment: BuildEnvironment, scope: ScopeDatasources
) -> frozenset[str]:
    """The entity keys `address` is a function of (`_entity_keys`)."""
    identifying = scope_facts(scope, environment).identifying
    return _entity_keys(address, {}, identifying, environment)


def lineage_reads(address: str, environment: BuildEnvironment) -> frozenset[str]:
    """The addresses the lineage of `address` reads directly."""
    concept = environment.concepts.get(address)
    if concept is None or concept.lineage is None:
        return frozenset()
    return frozenset(arg.address for arg in concept.lineage.concept_arguments)


def _group_to_addresses(address: str, environment: BuildEnvironment) -> frozenset[str]:
    concept = environment.concepts.get(address)
    if concept is None or not isinstance(concept.lineage, BuildFunction):
        return frozenset()
    return frozenset(
        arg.address
        for arg in concept.lineage.arguments[1:]
        if isinstance(arg, BuildConcept)
    )


def _grain_pin_addresses(address: str, environment: BuildEnvironment) -> frozenset[str]:
    concept = environment.concepts.get(address)
    if (
        concept is None
        or not isinstance(concept.lineage, BuildFunction)
        or concept.lineage.operator != FunctionType.GRAIN_PIN
    ):
        return frozenset()
    return _group_to_addresses(address, environment)


def _grouping_addresses(address: str, environment: BuildEnvironment) -> frozenset[str]:
    concept = environment.concepts.get(address)
    if concept is None or not isinstance(concept.lineage, BuildAggregateWrapper):
        return frozenset()
    return frozenset(b.address for b in concept.lineage.by)
