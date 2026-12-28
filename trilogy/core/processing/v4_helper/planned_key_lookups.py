"""Planned keys projected through lookups: the lookups, their merge and the
rendered keys."""

from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass

from trilogy.core.enums import Derivation, JoinType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import strict_fd_closure
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.nodes import GroupNode, MergeNode, StrategyNode
from trilogy.core.processing.nodes.base_node import readable_outputs

from .join_plan_model import JoinPlan
from .planned_join_keys import _carry_join_keys
from .planned_key_sides import _join_key_concepts, _origin_group
from .planned_key_widening import _carry_needs_own_node, _widen_scan_chain
from .planned_keys import _subtree_pinned_addresses
from .projection import concept_satisfiable
from .strategy_common import _projection_over


@dataclass(frozen=True)
class _KeySources:
    """Where `_project_planned_keys` finds a parent's planned keys: the plan,
    its sibling sides, built producers (`gated` ones keep a condition's rows)
    and a scan `source`."""

    parents: list[StrategyNode]
    plan: JoinPlan
    environment: BuildEnvironment
    producers: Sequence[StrategyNode]
    source: Callable[[list[BuildConcept]], StrategyNode | None] | None
    gated: Collection[int]
    # the authored relations' members
    authored: frozenset[str]


def _rendered_planned_keys(
    parent: StrategyNode,
    owed: list[BuildConcept],
    outputs: set[str],
    authored: frozenset[str],
) -> list[BuildConcept]:
    """The owed keys a projection over `parent` renders off its outputs."""
    # a projection only stands in for the in-place widening an aggregate
    # cannot take; anything widenable already declined what it skipped
    return [
        c
        for c in owed
        if isinstance(parent, GroupNode)
        and c.address not in authored
        and concept_satisfiable(c, outputs)
        and not _carry_needs_own_node(c, outputs)
    ]


def _planned_key_lookups(
    ks: _KeySources,
    parent: StrategyNode,
    owed: list[BuildConcept],
    rendered: list[BuildConcept],
    outputs: set[str],
) -> list[tuple[StrategyNode, frozenset[str]]]:
    """A lookup per owed key the parent's rows determine but do not render."""
    environment = ks.environment
    # what the parent's rows determine: its outputs, and a column pinned
    # to one literal on every row (`city = 'X'`), a constant there
    determined = (
        strict_fd_closure(
            environment, frozenset(outputs | _subtree_pinned_addresses(parent))
        )
        if len(owed) > len(rendered)
        else frozenset()
    )
    # an authored relation's member or a rowset handle pairs as authored,
    # never through a producer of it or a rendering off its mate's column
    return [
        lookup
        for c in owed
        if c not in rendered
        and c.address in determined
        and c.address not in ks.authored
        and c.derivation != Derivation.ROWSET
        and (
            lookup := _key_lookup(
                c,
                parent,
                determined,
                [
                    p
                    for p in ks.producers
                    if c.derivation != Derivation.ROOT or id(p) not in ks.gated
                ],
                environment,
            )
            or _sourced_lookup(
                c,
                parent,
                determined,
                outputs,
                ks.source if not _held_beside_keys(c, parent, ks.parents) else None,
                environment,
            )
        )
        is not None
    ]


def _lookup_merge(
    parent: StrategyNode,
    owed: list[BuildConcept],
    rendered: list[BuildConcept],
    lookups: list[tuple[StrategyNode, frozenset[str]]],
    environment: BuildEnvironment,
) -> StrategyNode:
    """`parent` merged with its key lookups' producers, one value per row."""
    # nodes carry no `identifier`: dedupe the producers by identity
    spokes = list({id(p): (p, keys) for p, keys in lookups}.values())
    looked_up = [
        c
        for c in owed
        if c not in rendered and any(c.address in p.output_lcl for p, _ in spokes)
    ]
    return MergeNode(
        input_concepts=readable_outputs([parent, *(p for p, _ in spokes)]),
        output_concepts=[*parent.output_concepts, *looked_up],
        environment=environment,
        parents=[parent, *(p for p, _ in spokes)],
        planned_pairs=PlannedPairs.star(parent, spokes),
        # one value looked up per parent row: the rows are the parent's, and a
        # stored key's scan holds others (a region no city left names)
        force_join_type=(
            JoinType.LEFT_OUTER
            if any(c.derivation == Derivation.ROOT for c in looked_up)
            else None
        ),
        grain=parent.resolve().grain,
    )


def _with_planned_keys(
    ks: _KeySources, parent: StrategyNode, origin: dict[int, str]
) -> StrategyNode:
    """`parent`, or a node over it carrying the planned keys it lacks."""
    environment = ks.environment
    gid = _origin_group(parent, origin)
    outputs = {c.address for c in parent.output_concepts}
    owed = _join_key_concepts(
        ks.parents, environment, set(ks.plan.keys_for(gid) if gid else ()) - outputs
    )
    rendered = _rendered_planned_keys(parent, owed, outputs, ks.authored)
    lookups = _planned_key_lookups(ks, parent, owed, rendered, outputs)
    if not rendered and not lookups:
        return parent
    node = parent
    if lookups:
        node = _lookup_merge(parent, owed, rendered, lookups, environment)
    if rendered:
        node = _projection_over(node, rendered, environment)
    if gid is not None:
        origin[id(node)] = gid
    return node


def _project_planned_keys(
    parents: list[StrategyNode],
    origin: dict[int, str],
    plan: JoinPlan,
    environment: BuildEnvironment,
    producers: Sequence[StrategyNode] = (),
    source: Callable[[list[BuildConcept]], StrategyNode | None] | None = None,
    gated: Collection[int] = (),
) -> list[StrategyNode]:
    """Hand each parent the planned keys widening in place could not. One its
    outputs render is projected over it: the plan pairs `min(x) by row_key`
    with an aggregate by `tree_id` on `row_key`. One they determine but do
    not render (`cluster_id`, computed off other aggregates) is looked up from
    a built producer keyed within the parent's outputs; with none, from a
    scan `source` plans of the key beside its own keys the parent holds
    (`tree_form` by `species` beside a summary's rows by `species`). A `gated`
    producer's rows are those a condition kept: it supplies derived keys, never
    a row column it passes through."""
    ks = _KeySources(
        parents,
        plan,
        environment,
        producers,
        source,
        gated,
        environment.all_scoped_join_group_members(),
    )
    return [_with_planned_keys(ks, parent, origin) for parent in parents]


def _keyed_by(key: BuildConcept, parent: StrategyNode) -> set[str]:
    """The columns a scan of `key` is looked up on: its own keys where the
    parent holds them, else the parent's grain, which determines it (`city`
    its `region`, and that region's `climate`)."""
    if key.keys and key.keys <= {o.address for o in parent.output_concepts}:
        return set(key.keys)
    return set(parent.resolve().grain.components)


def _held_beside_keys(
    key: BuildConcept, parent: StrategyNode, parents: list[StrategyNode]
) -> bool:
    """Another side holds `key` beside its own keys: the merge pairs through
    it, and a scan of the key would be a second copy of that side."""
    wanted = {key.address, *_keyed_by(key, parent)}
    return any(
        wanted <= {o.address for o in other.output_concepts}
        for other in parents
        if other is not parent
    )


def _sourced_lookup(
    key: BuildConcept,
    parent: StrategyNode,
    determined: frozenset[str],
    outputs: set[str],
    source: Callable[[list[BuildConcept]], StrategyNode | None] | None,
    environment: BuildEnvironment,
) -> tuple[StrategyNode, frozenset[str]] | None:
    """A lookup of `key` off a fresh scan of it beside its own keys, when the
    parent holds all of them: each parent row looks one value up."""
    keys = _keyed_by(key, parent)
    if (
        source is None
        or key.derivation != Derivation.ROOT
        or not keys
        or not keys <= outputs
    ):
        return None
    producer = source([environment.concepts[k] for k in sorted(keys)] + [key])
    producers = [producer] if producer is not None else []
    return _key_lookup(key, parent, determined, producers, environment)


def _key_lookup(
    key: BuildConcept,
    parent: StrategyNode,
    determined: frozenset[str],
    producers: Sequence[StrategyNode],
    environment: BuildEnvironment,
) -> tuple[StrategyNode, frozenset[str]] | None:
    """A producer of `key` and the keys to join it on: columns of its grain
    that determine the rest, so each parent row looks one value up (joined on
    less, its rows repeat per value). A key either side lacks is carried onto
    it: the parent determines it, so its rows stay put (`cell` beside a
    per-tree row), and the producer's grain holds it."""
    for producer in producers:
        if key.address not in producer.output_lcl:
            continue
        grain = frozenset(producer.resolve().grain.components)
        keys = _lookup_keys(parent, producer, grain, determined, environment)
        if not keys:
            continue
        carrier = _lookup_carrier(producer, grain, keys, environment)
        if _carry_lookup_keys(parent, carrier, keys, environment):
            return carrier, keys
    return None


def _lookup_carrier(
    producer: StrategyNode,
    grain: frozenset[str],
    keys: frozenset[str],
    environment: BuildEnvironment,
) -> StrategyNode:
    """The producer to widen with the lookup's keys: a copy where its outputs
    do not hold its grain, for it renders deduped to them and a key widened in
    place would undo that dedup for every other reader of it (`v0` by `city,
    species` over tree rows, carried on `tree_id` for a filter: FINAL's lookup
    on `city, species` then fans out)."""
    held = frozenset(c.address for c in producer.output_concepts)
    if keys <= held or grain <= strict_fd_closure(environment, held):
        return producer
    return producer.copy()


def _lookup_keys(
    parent: StrategyNode,
    producer: StrategyNode,
    grain: frozenset[str],
    determined: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str] | None:
    """The fewest grain columns the parent determines that determine the whole
    grain; columns both sides already hold are kept over ones to carry."""
    keys = set(grain & determined)
    if not keys or not grain <= strict_fd_closure(environment, keys):
        return None
    held = {o.address for o in parent.output_concepts} & producer.output_lcl.addresses
    for address in sorted(keys, key=lambda a: (a in held, a)):
        if grain <= strict_fd_closure(environment, keys - {address}):
            keys.discard(address)
    return frozenset(keys)


def _carry_lookup_keys(
    parent: StrategyNode,
    producer: StrategyNode,
    keys: frozenset[str],
    environment: BuildEnvironment,
) -> bool:
    """Project the lookup's keys off both sides; they are the producer's grain
    columns and ones the parent determines, so neither side's rows change."""
    for node in (producer, parent):
        held = {c.address for c in node.output_concepts}
        missing = _join_key_concepts([], environment, set(keys - held))
        if node is producer:
            for concept in missing:
                _widen_scan_chain(producer, concept, environment=environment)
        elif missing:
            _carry_join_keys([parent], missing, environment)
    return all(
        keys <= {c.address for c in node.output_concepts} for node in (producer, parent)
    )
