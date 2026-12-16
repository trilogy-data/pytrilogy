"""Per-derivation grouping rules.

Each rule takes the list of `(node_id, node_data)` pairs for one
derivation, the concept_graph, the in-progress `primary_group` map, and an
`ensure_assigned(derivation)` callback the orchestrator passes in so a
rule can demand its dependencies be bucketed on the fly. Most rules
ignore the trailing arguments; BASIC uses them to walk lineage ancestors
and key its buckets by the set of non-BASIC stopping groups.

One registry per shape concern, lookup by derivation, fallback to a default.
"""

from collections import defaultdict
from collections.abc import Callable
from functools import partial

from trilogy.core import graph as nx
from trilogy.core.enums import Derivation

from .constants import DepthLabel
from .edges import EdgeMap, lineage_predecessors
from .group_rule_aggregates import _apply_grouping_mode, partition_aggregates
from .group_rule_base import (
    EnsureAssignedFn,
    NodeItem,
    _add_member,
    _add_members,
    _bucket_for,
    _by_shape,
)
from .group_rule_roots import partition_roots
from .group_rule_signatures import (
    partition_basics_by_signature,
    partition_filters_by_signature,
    partition_windows,
)
from .models import ConceptAttrs, GroupBucket

PartitionFn = Callable[
    [
        list[NodeItem],
        nx.DiGraph,
        EdgeMap,
        dict[str, ConceptAttrs],
        dict[str, str],
        EnsureAssignedFn,
        frozenset[str],
    ],
    list[GroupBucket],
]


def partition_by_depth_and_grain(
    items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    ensure_assigned: EnsureAssignedFn,
    output_addresses: frozenset[str] = frozenset(),
) -> list[GroupBucket]:
    """Default rule: two nodes share a group iff they have the same
    ``label``, ``depth_label``, ``grain`` and ``grouping_mode``. Label
    keeps inner-rowset concepts in their own buckets; depth keeps a d1
    aggregate (filter input) and a d0 aggregate (post-filter) in
    distinct scans at the same grain; ``grouping_mode`` keeps STANDARD
    aggregates separate from ROLLUP/CUBE/GROUPING_SETS so each gets the
    GROUP BY clause it needs (one CTE can't carry both a flat GROUP BY
    and a GROUP BY ROLLUP). ``grouping_mode`` is ``None`` for non-
    aggregate concepts and harmlessly collapses to a single value
    there."""
    buckets: list[GroupBucket] = []
    for (label, depth_label, grain, grouping_mode), members in _by_shape(items).items():
        bucket = _bucket_for(depth_label, members[0][1].derivation, grain, label=label)
        _apply_grouping_mode(bucket, grouping_mode)
        _add_members(bucket, members)
        buckets.append(bucket)
    return buckets


def _partition_by_scope(
    items: list[NodeItem],
    derivation: Derivation,
    key_of: Callable[[str, ConceptAttrs], tuple[object, str | None]],
) -> list[GroupBucket]:
    """One bucket per `(scope, key_of(...))`, never per depth: the members are
    one population whichever phase reads them. Keyed on the SCOPE, not the
    full label, so the `@condition` phase suffix does not split a SELECT read
    from a WHERE read. The bucket surfaces at its most-downstream member depth
    so it produces the SELECT output AND carries the WHERE, and its grain is
    the union of its members' (same rows, so a wider grain only widens
    ride-through within the one CTE). `key_of` also names the discriminator."""
    members_by_key: dict[tuple, list[NodeItem]] = defaultdict(list)
    discriminators: dict[tuple, str | None] = {}
    for node, data in items:
        key, discriminator = key_of(node, data)
        full_key = (data.scope, key, data.grouping_mode)
        members_by_key[full_key].append((node, data))
        discriminators[full_key] = discriminator
    buckets: list[GroupBucket] = []
    for full_key, members in members_by_key.items():
        scope, key, grouping_mode = full_key
        depths = {d.depth_label for _, d in members}
        depth_label = (
            DepthLabel.STAR
            if DepthLabel.STAR in depths
            else DepthLabel.D0 if DepthLabel.D0 in depths else DepthLabel.D1
        )
        bucket = _bucket_for(depth_label, derivation, frozenset(), label=scope)
        if (discriminator := discriminators[full_key]) is not None:
            bucket.discriminator = discriminator
        if derivation == Derivation.ROWSET:
            assert isinstance(key, str)
            bucket.boundary = key
        _apply_grouping_mode(bucket, grouping_mode)
        for node, data in members:
            bucket.grain_components |= data.grain_components
            _add_member(bucket, node, data)
        buckets.append(bucket)
    return buckets


def _rowset_key(node: str, data: ConceptAttrs) -> tuple[object, str | None]:
    assert data.boundary is not None
    return data.boundary, f"rowset:{data.boundary}"


def _constant_key(node: str, data: ConceptAttrs) -> tuple[object, str | None]:
    return data.grain_components, None


def _union_arms_key(
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    node: str,
    data: ConceptAttrs,
) -> tuple[object, str | None]:
    arms = frozenset(
        concept_attrs[pred].scope
        for pred in lineage_predecessors(concept_graph, concept_edges, node)
    )
    return arms, "|".join(sorted(arms))


def partition_rowsets(
    items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    ensure_assigned: EnsureAssignedFn,
    output_addresses: frozenset[str] = frozenset(),
) -> list[GroupBucket]:
    """Every handle of one rowset shares a row population (the rowset is one
    sub-query, planned in full by `gen_rowset`), so they all bucket into a
    single boundary group by rowset identity: never per-column grain (which
    the FINAL node would have to rejoin on grain keys, degrading to `1=1` for
    grain-mismatched contributors) and never per-depth (an arm's `count(...)
    by dims` reads the d0 dim handles; a split d1 handle group strands its
    per-arm filter at FINAL and the aggregate counts unfiltered rows)."""
    return _partition_by_scope(items, Derivation.ROWSET, _rowset_key)


def partition_constants(
    items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    ensure_assigned: EnsureAssignedFn,
    output_addresses: frozenset[str] = frozenset(),
) -> list[GroupBucket]:
    """A constant is the same value at every grain and phase, so a constant
    referenced in both the SELECT (d*) and a WHERE (d1) is one population.
    Split by depth, a constant-only WHERE strands on the upstream d1
    condition-feeder group whose filtered output the downstream SELECT
    constant simply rebuilds (`gen_constant` ignores parents), dropping the
    filter (`select today where date_add(current_date(), day, -30) < today`).
    Keyed by grain too."""
    return _partition_by_scope(items, Derivation.CONSTANT, _constant_key)


def partition_unions(
    items: list[NodeItem],
    concept_graph: nx.DiGraph,
    concept_edges: EdgeMap,
    concept_attrs: dict[str, ConceptAttrs],
    primary_group: dict[str, str],
    ensure_assigned: EnsureAssignedFn,
    output_addresses: frozenset[str] = frozenset(),
) -> list[GroupBucket]:
    """Sibling unions over one arm family stack into ONE UnionNode: key on
    the arm scopes, never grain. The family's members can differ in grain
    (`union(amt, zero)` is at `k1`, `union(k1, k2)` at `k1|k2`), and a
    per-grain split would hand the FINAL two stacked sources to join on
    nothing. The arm scopes are the labels of the union's lineage parents
    (see `union_arms`)."""
    return _partition_by_scope(
        items,
        Derivation.UNION,
        partial(_union_arms_key, concept_graph, concept_edges, concept_attrs),
    )


# Per-derivation registry. Any derivation not in here uses the default rule.
GROUPING_RULES: dict[Derivation, PartitionFn] = {
    Derivation.ROOT: partition_roots,
    Derivation.BASIC: partition_basics_by_signature,
    Derivation.FILTER: partition_filters_by_signature,
    Derivation.ROWSET: partition_rowsets,
    Derivation.AGGREGATE: partition_aggregates,
    Derivation.CONSTANT: partition_constants,
    Derivation.WINDOW: partition_windows,
    Derivation.UNION: partition_unions,
}


DEFAULT_RULE: PartitionFn = partition_by_depth_and_grain
