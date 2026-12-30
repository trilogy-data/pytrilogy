"""The keys a merge's sides join on: each pair's covered keys, read through
the domain graph, twins and the within rule, and the binders an equated
key brings."""

from __future__ import annotations

from collections.abc import Callable, Collection, Sequence

from trilogy.core.graph_models import datasource_node
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.environment import BuildEnvironment, SpanScope
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.join_key_groups import (
    authored_join_pair_candidates,
    axis_member_keys,
)

from .join_facts import JoinFacts, SideFacts, _MergeSides
from .join_key_pairs import _covered_keys


def _absent_beside(
    keyspace: Keyspace, canon_node: Callable[[str], str]
) -> frozenset[tuple[str, str]]:
    """`JoinFacts.absent_beside` over the requested concepts: a unique
    property (`tail_num` of `aircraft_id`) is absent where its key is. The
    region's own keys are present on it, requested or not (`model_code`
    beside a model no aircraft flies)."""
    keyed = [a for a in keyspace.keys_by_address if keyspace.keys_of(a)]
    return frozenset(
        (canon_node(absent), canon_node(present))
        for region in keyspace.live_regions
        if region.spans
        for absent in keyed
        if not keyspace.defined_on(absent, region)
        for present in (
            *region.present,
            *(p for p in keyed if keyspace.defined_on(p, region)),
        )
    )


def _join_facts(
    sides: dict[str, SideFacts],
    merge_sides: _MergeSides,
    environment: BuildEnvironment,
    canon_node: Callable[[str], str],
    scope: SpanScope,
    declared: frozenset[str],
    full_join_keys: set[str],
    equal_nodes: set[str],
    pairs: tuple[
        dict[frozenset[str], frozenset[str]], dict[frozenset[str], frozenset[str]]
    ],
    demanded_domains: Collection[str],
    seed: str | None,
    applied: Sequence[BoolExpr],
    consumer_applied: Sequence[BoolExpr],
) -> JoinFacts:
    covered, boundary_covered, proven_covered, gated_covered, read_through = (
        _covered_keys(
            sides,
            merge_sides.sources,
            merge_sides.concepts,
            environment,
            frozenset(full_join_keys) | declared,
        )
    )
    span_families = {
        canon_node(key): canon_node(axis)
        for axis in environment.scoped_join_key_groups
        for key in axis_member_keys(axis, environment)
    }
    keyspace = scope.keyspace
    return JoinFacts(
        sides=sides,
        full_join_keys=frozenset(full_join_keys),
        equal_keys=frozenset(equal_nodes),
        # scoped_partial_derived is a subset: every merge source is a group member
        scoped_keys=frozenset(
            canon_node(a) for a in environment.all_scoped_join_group_members()
        ),
        statement_anchor_keys=frozenset(
            canon_node(a) for a in environment.domain_graph.statement_subset_anchors()
        ),
        # the join tree bases on the complete source providing an anchor key so
        # co-anchored optional sources stay LEFT
        anchor_keys=frozenset(
            canon_node(a) for a in environment.domain_graph.left_anchor_keys()
        ),
        # ROOT-member authored join groups pivot the join tree first, so the
        # authored equality is the pairing between the sides regardless of
        # cheaper shared-key edges. Derived/rowset-keyed groups are excluded;
        # their ordering rides the rowset exposure machinery.
        authored_join_keys=frozenset(
            canon_node(pair.canonical.address)
            for pair in authored_join_pair_candidates(environment)
        ),
        authored_members=frozenset(
            canon_node(a) for a in environment.domain_graph.authored_join_members()
        ),
        region_partition=tuple(
            frozenset(canon_node(span) for span in spans) for spans in keyspace.families
        ),
        # a visible dim attribute licenses its key only when the STATEMENT
        # demands that region: `name` under `label` does not
        demanded_domains=frozenset(
            canon_node(a)
            for a in (scope.own | set(demanded_domains)) - scope.unextended
        ),
        held_keys=frozenset(canon_node(a) for a in scope.held),
        absent_beside=_absent_beside(keyspace, canon_node),
        span_families=span_families,
        padded_join=bool(environment.domain_graph.padded_members()),
        pair_keys=pairs[0],
        pair_gaps=pairs[1],
        seed=datasource_node(seed) if seed else None,
        applied=tuple(applied),
        consumer_applied=tuple(consumer_applied),
        covered=covered,
        boundary_covered=boundary_covered,
        proven_covered=proven_covered,
        gated_covered=gated_covered,
        read_through=read_through,
    )
