"""Each merge side's facts: its partial, nullable and rollup-padded nodes,
its keys and held spans, the stated walk order, and the guard against a
keyless join between row-bearing sides."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from itertools import permutations
from typing import Any

from trilogy.core.enums import (
    Derivation,
    Granularity,
    Purpose,
    SourceType,
)
from trilogy.core.exceptions import UnresolvableQueryException
from trilogy.core.graph_models import datasource_node
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import (
    BuildEnvironment,
)
from trilogy.core.models.build.functional_dependency import (
    row_keys,
    strict_fd_closure,
)
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.processing.aggregate_rollup import pending_rollups
from trilogy.core.processing.null_provenance import (
    NullProvenance,
    provenance,
)
from trilogy.core.processing.utility import (
    applied_atoms,
    equivalent_addresses,
    padded_sources,
    set_sources,
)

from .join_facts import (
    DataSource,
    JoinFacts,
    JoinOrderOutput,
    SideFacts,
    _key_holders,
    _MergeSides,
)
from .join_rows import (
    _join_bases,
    _keyless_metric_grain,
    leaf_tables,
)


def held_region_spans(source: DataSource) -> frozenset[str]:
    """Spans a source holds a region's rows on; a leaf holds none."""
    return source.region_spans if isinstance(source, QueryDatasource) else frozenset()


def _row_tables(ds: DataSource) -> frozenset[str]:
    """The leaf tables every row of `ds` holds a row of: those under a source
    no join of `ds` NULL-pads, bar a set only a subselect reads. A union's
    rows are either arm's."""
    if not isinstance(ds, QueryDatasource):
        return frozenset({ds.identifier})
    if ds.source_type in (SourceType.UNION, SourceType.RECURSIVE):
        return frozenset()
    skipped = padded_sources(ds.joins, _join_bases(ds)) | set_sources(ds)
    return frozenset().union(
        *(_row_tables(sub) for sub in ds.datasources if sub.identifier not in skipped)
    )


def _reads_scoped_join(ds: DataSource, members: frozenset[str]) -> bool:
    if not members or not isinstance(ds, QueryDatasource):
        return False
    return any(
        pair.left.address in members or pair.right.address in members
        for join in ds.joins
        if isinstance(join, Join)
        for pair in join.pairs or []
    ) or any(_reads_scoped_join(sub, members) for sub in ds.datasources)


def _total_input(ds: DataSource) -> str | None:
    """The table a total reads every row of with no join, filter or limit
    between: a total holds its row exactly when its input does (an empty
    input's group is no row), so it has one wherever that table has one."""
    while isinstance(ds, QueryDatasource):
        if (
            ds.joins
            or ds.condition is not None
            or ds.limit is not None
            or len(ds.datasources) != 1
            or ds.source_type in (SourceType.UNION, SourceType.RECURSIVE)
        ):
            return None
        ds = ds.datasources[0]
    return ds.identifier


def partial_binding_sources(ds: DataSource, address: str) -> frozenset[str]:
    """Identifiers of the leaf tables whose own ``~`` column on ``address``
    makes this source partial against it.

    Two sides with the SAME set are two projections of one binding: whatever
    subset of the key they cover, they cover the same one, and neither holds
    members the other lacks. Different sets are peer facts (sales and returns
    each referencing their own slice of the group domain), and a join between
    them owes both sides' rows."""
    if isinstance(ds, BuildDatasource):
        return (
            frozenset({ds.identifier})
            if address in ds.column_level_partial_addresses
            else frozenset()
        )
    out: frozenset[str] = frozenset()
    for sub in ds.datasources:
        out |= partial_binding_sources(sub, address)
    stamped = any(c.address == address for c in ds.partial_concepts)
    # an unnest drops the owners whose list is empty: its own subset
    if stamped and any(isinstance(j, UnnestJoin) for j in ds.joins):
        return out | {ds.identifier}
    # a rowset boundary built not to extend a span (its reader holds the
    # region) is partial on the handle with no leaf `~` behind it: the
    # boundary is the binding, and two projections of it are one
    if not out and stamped:
        return frozenset({ds.identifier})
    return out


def _sole_projected_relation(ds: DataSource) -> str | None:
    """The identifier of the one relation this source only projects (and
    possibly dedups): a single parent, and nothing it computes itself changes
    the row set. Two such sources over the same relation hold the SAME rows
    under different columns, so pairing them is never a cross product no matter
    what their axes look like. An aggregating source is excluded: `sum(x) by k1`
    beside `sum(y) by k2` over one scan is an authored fan-out, not a lost key.
    """
    if not isinstance(ds, QueryDatasource) or len(ds.datasources) != 1:
        return None
    if any(
        concept.purpose == Purpose.METRIC or concept.derivation == Derivation.AGGREGATE
        for concept in ds.output_concepts
    ):
        return None
    return ds.datasources[0].identifier


def _row_independent(ds: DataSource) -> bool:
    """True when cross-joining this source cannot fan out row counts: no
    grain, an authored literal fan-out, or every column it exposes is
    single-row (the `utility.calculate_graph_relevance` rule: a single-row
    concept can always be crossjoined)."""
    if not ds.grain.components:
        return True
    # An UNNEST source here is the standalone literal flavor (`unnest([1,2,3])
    # as value` beside an unrelated scan): its fan-out is authored by the
    # query, not a lost join key. A row-correlated unnest rides an UnnestJoin,
    # never a keyless SourceJoin. One carrying its parent's columns beside
    # the elements (`group_id` beside `unnest(group_regions)`) is correlated.
    if isinstance(ds, QueryDatasource) and ds.source_type == SourceType.UNNEST:
        elements = {c.address for c in ds.join_derived_concepts}
        return all(c.address in elements for c in ds.output_concepts)
    outputs = ds.output_concepts
    if bool(outputs) and all(c.granularity == Granularity.SINGLE_ROW for c in outputs):
        return True
    # A global-aggregate scalar carries a SELF-grain (grain = the metric
    # itself) rather than an empty grain; with no keys there is no row axis to
    # pair on and the cross join is the plan (the `calculate_graph_relevance`
    # metric rule). A KEYED metric is a per-group aggregate with a real axis,
    # so it stays subject to the guard.
    return _keyless_metric_grain(ds)


def _closure_keys(
    concept: BuildConcept, environment: BuildEnvironment | None
) -> frozenset[str]:
    """The keys whose rows determine `concept`: its declared keys, or for a
    bare key the rows of every table binding it."""
    if environment is None:
        return frozenset(concept.keys or ())
    return row_keys(concept, environment)


def _key_closure(
    ds: DataSource, environment: BuildEnvironment | None
) -> frozenset[str]:
    """The source's outputs plus everything reachable through row keys
    (`_closure_keys`) and pseudonyms, to fixpoint, before canonicalization."""
    frontier: set[str] = set()
    for concept in ds.output_concepts:
        frontier.add(concept.address)
        frontier.update(concept.pseudonyms)
        frontier.update(_closure_keys(concept, environment))
    closure: set[str] = set()
    while frontier:
        addr = frontier.pop()
        if addr in closure:
            continue
        closure.add(addr)
        if environment is None:
            continue
        concept_ref = environment.concepts.get(
            addr
        ) or environment.alias_origin_lookup.get(addr)
        if concept_ref is None:
            continue
        frontier.update(_closure_keys(concept_ref, environment))
        frontier.update(concept_ref.pseudonyms)
    return frozenset(closure)


@dataclass(frozen=True)
class _JoinAxes:
    """The axis views of a join tree's sources. Every keyless join re-asks
    them for the same sources; memoized so the guard stays proportional to
    the tree rather than to joins x tree."""

    ds_node_map: dict[str, DataSource]
    canonical: dict[str, str]
    environment: BuildEnvironment | None
    direct_cache: dict[str, frozenset[str]] = field(default_factory=dict)
    closure_cache: dict[str, frozenset[str]] = field(default_factory=dict)
    independent_cache: dict[str, bool] = field(default_factory=dict)

    def _canon(self, addresses: Iterable[str]) -> frozenset[str]:
        return frozenset(self.canonical.get(a, a) for a in addresses)

    def row_independent(self, node: str) -> bool:
        if node not in self.independent_cache:
            self.independent_cache[node] = _row_independent(self.ds_node_map[node])
        return self.independent_cache[node]

    def direct_axis(self, node: str) -> frozenset[str]:
        """Addresses this source can actually be JOINED ON: the columns it
        projects. Hidden outputs count (rendered, just masked). A grain
        component the source never emits does NOT count: you cannot join on a
        column that isn't there."""
        if node not in self.direct_cache:
            # pseudonyms are same-value addresses (an alias output IS its
            # source column): the axis a sibling renders under the original name
            self.direct_cache[node] = self._canon(
                equivalent_addresses(self.ds_node_map[node].output_concepts)
            )
        return self.direct_cache[node]

    def key_closure(self, node: str) -> frozenset[str]:
        """The addresses whose rows FD-determine this source's PROJECTED
        values (`_key_closure`). A rename chain can hide its key several
        environment hops deep. Seeded from outputs only, for the same reason
        as `direct_axis`."""
        if node not in self.closure_cache:
            self.closure_cache[node] = self._canon(
                _key_closure(self.ds_node_map[node], self.environment)
            )
        return self.closure_cache[node]


def _keyless_offenders(axes: _JoinAxes, right: str, tree: set[str]) -> list[str]:
    """The row-bearing sources in `tree` a keyless join of `right` would
    cross with though they share an axis or a relation."""
    right_direct = axes.direct_axis(right)
    right_closure = axes.key_closure(right)
    right_relation = _sole_projected_relation(axes.ds_node_map[right])
    return sorted(
        d
        for d in tree
        if not axes.row_independent(d)
        and (
            right_closure & axes.direct_axis(d)
            or right_direct & axes.key_closure(d)
            # Axis-disjoint but the same rows: two projections of one
            # relation are correlated by construction, so the shared
            # axis test never sees them (a union-TVF arm's key and
            # value close over different domains).
            or (
                right_relation is not None
                and right_relation == _sole_projected_relation(axes.ds_node_map[d])
            )
        )
    )


def _raise_if_keyless_row_bearing_join(
    joins: list[JoinOrderOutput],
    ds_node_map: dict[str, DataSource],
    canonical: dict[str, str],
    environment: BuildEnvironment | None,
) -> None:
    """A keyless join between row-bearing sources is a planner bug when the
    sides SHARE a join axis the planner failed to use, or when they are two
    projections of ONE relation (``_sole_projected_relation``) and so hold the
    same rows however their axes look. The axis test is FD-aware: one side's
    outputs (hidden included, since hiding is how an axis gets lost) closed
    over row keys and pseudonyms, intersected with the
    other side's direct addresses, after canonicalization. Axis-DISJOINT
    row-bearing sides off DIFFERENT relations cross-join legitimately
    (selecting an aggregate without its grouping key is an authored fan-out),
    as does a row-independent side (constant / global-aggregate scalar).

    Hard failure by design: silently shipping the cartesian is the worse
    outcome. When this fires, the fix belongs upstream in the demand/contract
    passes that let the axis go missing, not in relaxing the check."""
    axes = _JoinAxes(ds_node_map, canonical, environment)
    # the tree's base is no join's right side: a keyless join onto it names
    # no left
    tree = set(ds_node_map) - {j.right for j in joins}
    for j in joins:
        if j.left is not None:
            tree.add(j.left)
        tree.update(j.lefts)
        if not j.keys and not axes.row_independent(j.right):
            offenders = _keyless_offenders(axes, j.right, tree)
            if offenders:
                raise UnresolvableQueryException(
                    "Planner emitted a keyless join between row-bearing sources "
                    "that share a join axis or one source relation: "
                    f"{ds_node_map[j.right].identifier} onto "
                    f"{', '.join(ds_node_map[d].identifier for d in offenders)}. "
                    "This would render as a cross join (ON 1=1) and fan out; "
                    "the join axis was lost upstream. This is a planner bug."
                )
        tree.add(j.right)


@dataclass(frozen=True)
class _SideNodes:
    """The nodes a side's datasource marks partial, nullable and rollup-padded,
    in the merge's spelling."""

    own_partials: set[str]
    partials: set[str]
    nullables: set[str]
    padded: set[str]


def _side_nodes(
    datasource: DataSource,
    environment: BuildEnvironment,
    canon_node: Callable[[str], str],
    stamp: NullProvenance,
    held: frozenset[str],
) -> _SideNodes:
    own_partials = {canon_node(c.address) for c in datasource.partial_concepts}
    # A LEFT scoped join on a derived key has no datasource column binding
    # to carry Modifier.PARTIAL. The merge keeps that key as a distinct
    # output present ONLY on the partial side (the complete side outputs
    # the canonical), so intersecting outputs with scoped_partial_derived
    # marks exactly the partial side. Root/rowset partial keys carry
    # partiality through the column-partial / rowset machinery and are
    # excluded, since a rowset key also survives as a distinct output.
    partial_nodes = own_partials | {
        canon_node(c.address)
        for c in datasource.output_concepts
        if c.address in environment.scoped_partial_derived
    }
    nullable_nodes = {canon_node(c.address) for c in datasource.nullable_concepts}
    if held:
        # a `?` binding's NULL is a value (an undated sale), not padding
        value_null = {c.address for c in datasource.output_concepts if stamp.values(c)}
        nullable_nodes -= {
            canon_node(a) for a in stamp.padded_by(held) if a not in value_null
        }
    padded_nodes = {canon_node(a) for a in stamp.rollup}
    return _SideNodes(own_partials, partial_nodes, nullable_nodes, padded_nodes)


def _unfinished_rollups(datasource: DataSource) -> set[str]:
    """A partial still to be re-aggregated is not a value of any key
    (`Rollup.partial_is_not_a_key`)."""
    if not isinstance(datasource, QueryDatasource):
        return set()
    return {
        c.address for c in pending_rollups(datasource.rollup_concepts, datasource.grain)
    }


@dataclass(frozen=True)
class _SideKeys:
    """A side's visible columns by node, and which of them its datasource
    marks partial, nullable (a value NULL or not) and rollup-padded."""

    concepts: dict[str, BuildConcept] = field(default_factory=dict)
    partials: set[str] = field(default_factory=set)
    nullables: set[str] = field(default_factory=set)
    values: set[str] = field(default_factory=set)
    rollups: set[str] = field(default_factory=set)


def _side_keys(
    visible: list[BuildConcept],
    unfinished: set[str],
    canon_node: Callable[[str], str],
    nodes: _SideNodes,
    stamp: NullProvenance,
) -> _SideKeys:
    out = _SideKeys()
    # a side carrying the total is the one that brings the total's row
    holds_total = any(_computes_one_row(c) for c in visible)
    for concept in visible:
        if concept.address in unfinished:
            continue
        node = canon_node(concept.address)
        out.concepts.setdefault(node, concept)
        if node in nodes.partials:
            out.partials.add(node)
        # the FIRST concept spelling the node decides the provenance
        if (
            node in nodes.nullables
            and node not in out.nullables
            and (holds_total or not _null_beside_total(concept, stamp))
        ):
            out.nullables.add(node)
            if stamp.values(concept):
                out.values.add(node)
        if node in nodes.padded:
            out.rollups.add(node)
    return out


def _null_beside_total(concept: BuildConcept, stamp: NullProvenance) -> bool:
    """A key NULL only on the row a total keeps in the select being built; a
    rowset's body has returned that row, so its columns hold it."""
    return (
        concept.derivation != Derivation.ROWSET
        and concept.address in stamp.beside_total
        and not stamp.values(concept)
    )


def _hosts_domain(
    datasource: DataSource,
    canon_node: Callable[[str], str],
    host_canon: set[str] | None,
    own_partials: set[str],
) -> bool:
    """Hosting a domain requires binding it COMPLETELY: a side carrying a `~`
    key only partially (the fact's FK column) exposes the address but not the
    domain, so it can never out-host the preserved span. Own-level marks, not
    the deep collection: a span that completed a key against its dimension
    clears its own mark while the raw fact scan below it keeps one."""
    return (
        host_canon is not None
        and host_canon
        <= {canon_node(c.address) for c in datasource.output_concepts} - own_partials
    )


def _held_spans(
    datasource: DataSource, canon_node: Callable[[str], str], held: frozenset[str]
) -> frozenset[str]:
    """A side holding a region's rows (its domain, or whatever read it) hosts
    that region's extension rows on the join keyed by its span, whatever
    columns it emits: the contract, not an inference from the bindings. Not on
    a span this merge is built not to extend (a rowset body whose reader holds
    the region): those rows are not this plan's to return."""
    return frozenset(
        canon_node(span) for span in held_region_spans(datasource) if span not in held
    )


def _side_facts(
    datasource: DataSource,
    environment: BuildEnvironment,
    canon_node: Callable[[str], str],
    host_canon: set[str] | None,
    held: frozenset[str],
) -> tuple[SideFacts, dict[str, BuildConcept]]:
    """One side's facts (bar `span_padding`, which reads every side), and the
    concept it spells each of its columns with."""
    stamp = provenance(datasource)
    nodes = _side_nodes(datasource, environment, canon_node, stamp, held)
    unfinished = _unfinished_rollups(datasource)
    visible = [
        c
        for c in datasource.output_concepts
        if c.address not in datasource.hidden_concepts
    ]
    keys = _side_keys(visible, unfinished, canon_node, nodes, stamp)
    facts = SideFacts(
        columns=frozenset(keys.concepts),
        partials=frozenset(keys.partials),
        nullables=frozenset(keys.nullables),
        value_nullables=frozenset(keys.values),
        extent_nullables=frozenset(
            keys.nullables & {canon_node(a) for a in stamp.extent}
        ),
        guest_padded=frozenset(keys.nullables & {canon_node(a) for a in stamp.guest}),
        rollup_padded=frozenset(keys.rollups),
        grain=frozenset(canon_node(a) for a in datasource.grain.components),
        determined=frozenset(
            canon_node(a)
            for a in strict_fd_closure(environment, datasource.grain.components)
        ),
        hosts=_hosts_domain(datasource, canon_node, host_canon, nodes.own_partials),
        one_row=bool(keys.concepts) and all(_computes_one_row(c) for c in visible),
        arm=_reads_arm(datasource),
        held_spans=_held_spans(datasource, canon_node, held),
        filters=tuple(applied_atoms(datasource)),
        leaves=leaf_tables(datasource),
        row_tables=_row_tables(datasource),
        reads_scoped_join=_reads_scoped_join(
            datasource, environment.all_scoped_join_group_members()
        ),
        total_of=_total_input(datasource),
        span_bindings={
            canon_node(c.address): partial_binding_sources(datasource, c.address)
            for c in datasource.partial_concepts
        },
    )
    return facts, keys.concepts


def _computes_one_row(concept: BuildConcept) -> bool:
    """A one-row value this query computes: a constant, a `by *` total, or an
    expression over those. One a datasource stores (`property <*>.watermark`)
    has the rows its table holds, which may be none."""
    if concept.granularity != Granularity.SINGLE_ROW:
        return False
    if concept.derivation in (Derivation.CONSTANT, Derivation.AGGREGATE):
        return True
    if concept.lineage is None:
        return False
    return all(_computes_one_row(arg) for arg in concept.lineage.concept_arguments)


def _reads_arm(datasource: DataSource) -> bool:
    if isinstance(datasource, BuildDatasource):
        grain = datasource.grain.components
        return bool(grain) and grain <= {c.address for c in datasource.partial_concepts}
    return len(datasource.datasources) == 1 and _reads_arm(datasource.datasources[0])


def _subset_bindings(side: SideFacts, declared: frozenset[str]) -> frozenset[str]:
    """The keys a side binds as `~`: its partials, or for an arm of a union
    only those a `declared` subset relation names."""
    return side.partials & declared if side.arm else side.partials


def _binding_tiers(
    sides: Mapping[str, SideFacts],
    pair_keys: Mapping[frozenset[str], frozenset[str]],
    declared: frozenset[str],
) -> dict[str, int]:
    """Where a side's `~` bindings put it: one partial on a key it pairs on
    after every side that is not, and after those one binding a key as `~`
    whose partner binds it completely (its anchor: the member's rows hang off
    the anchor's)."""
    tier: dict[str, int] = defaultdict(int)
    for pair, keys in pair_keys.items():
        if len(pair) != 2:
            continue
        for side, other in permutations(pair):
            if _subset_bindings(sides[side], declared) & keys - sides[other].partials:
                tier[side] = 2
            elif sides[side].partials & keys:
                tier[side] = max(tier[side], 1)
    return tier


def _solid_holders(
    facts: JoinFacts, holders: Mapping[str, set[str]]
) -> dict[str, set[str]]:
    """Each value-nullable key's holders that hold no region, in a merge
    where some side holds one: they pair on it before a region's rows unite.
    A padded NULL is no member of the NULL group an aggregate the region does
    not feed computes on the key."""
    if not facts.held_spans:
        return {}
    out: dict[str, set[str]] = {}
    for key, held_by in holders.items():
        solid = {s for s in held_by if not facts.side(s).held_spans}
        if len(solid) > 1 and any(key in facts.side(s).value_nullables for s in solid):
            out[key] = solid
    return out


# a key's shape: not authored, not a value-nullable key between region-free
# holders, not a held span, the most other spans a holder holds, how many
# sides the plan pairs on it
KeyShape = tuple[bool, bool, bool, int, int]


# where a key comes: its shape, and the holders it places
KeyTerm = tuple[KeyShape, set[str]]


def _key_terms(facts: JoinFacts, holders: Mapping[str, set[str]]) -> list[KeyTerm]:
    """Where each planned key comes, with the holders it places. It is
    shape, and reverses without moving rows: an authored key (scoped join /
    merge relation), then a value-nullable key between the sides holding no
    region (`_solid_holders`), then a span some side holds a region on, then
    the key held by a side holding the fewest other spans, then the key the
    plan pairs the fewest sides on.

    What decides rows the walk waits for whatever the order: a side holding
    the rows of a span it pairs on with no side joins after that stitch
    (`JoinFacts.stitches`), a `~` side meets a coarser one only through its
    anchor (`JoinFacts.transits`), and a side joins on all that relates it
    to the tree where it can (`JoinFacts.whole`)."""
    out: list[KeyTerm] = []
    for key, held_by in holders.items():
        others = max(len(facts.side(s).held_spans - {key}) for s in held_by)
        authored = key not in facts.authored_join_keys
        shape = (authored, True, key not in facts.held_spans, others, len(held_by))
        out.append((shape, held_by))
    for solid in _solid_holders(facts, holders).values():
        out.append(((True, False, False, 0, len(solid)), solid))
    return out


def _shape_terms(
    ranks: Mapping[str, int],
    sides: Mapping[str, SideFacts],
    pair_keys: Mapping[frozenset[str], frozenset[str]],
    declared: frozenset[str],
) -> dict[str, tuple[int, int, bool]]:
    """Where a side comes for the plan's shape alone: its `~` bindings
    (`_binding_tiers`), then `ranks` (the plan's order), then, between sides
    the plan ranks alike, the one holding the merge's rows, whose feeders
    hang LEFT off it instead of meeting FULL before it arrives."""
    tiers = _binding_tiers(sides, pair_keys, declared)
    # a side the plan left out comes after the ones it states
    last = max(ranks.values(), default=-1) + 1
    return {
        node: (tiers[node], ranks.get(node, last), not side.hosts)
        for node, side in sides.items()
    }


def _places(terms: Mapping[str, Any]) -> dict[str, int]:
    """Each side's place under its term; sides of one term share a place."""
    place = {term: i for i, term in enumerate(sorted(set(terms.values())))}
    return {node: place[term] for node, term in terms.items()}


def _stated_order(
    ranks: Mapping[str, int], facts: JoinFacts, declared: frozenset[str]
) -> dict[str, int]:
    """The one order the walk joins a merge's sides in. A side comes where
    the best key the plan pairs it on puts it: a key is placed by its shape
    (`_key_terms`), then by where the plan's
    shape puts its holders (`_shape_terms`, over `ranks`, the plan's
    order), so a lookup follows the rows it hangs off. Sides one key places
    alike come in the shape's order. All of it reads the built sides, so no
    plan states it: resolve does, once for the merge, before the walk."""
    sides, pair_keys = facts.sides, facts.pair_keys
    shape = _places(_shape_terms(ranks, sides, pair_keys, declared))
    best: dict[str, tuple[KeyShape, tuple[int, ...]]] = {}
    for key_shape, held_by in _key_terms(facts, _key_holders(pair_keys)):
        places = tuple(sorted(shape[side] for side in held_by))
        term = (key_shape, places)
        for side in held_by:
            best[side] = min(best.get(side, term), term)
    # a side the plan pairs on nothing comes after the ones it pairs
    return _places(
        {node: (node not in best, best.get(node, ()), shape[node]) for node in sides}
    )


def _merge_sides(
    datasources: Sequence[DataSource],
    environment: BuildEnvironment,
    canon_node: Callable[[str], str],
    host_grain: set[str] | None,
    held: frozenset[str],
) -> _MergeSides:
    out = _MergeSides({}, {}, {})
    host_canon = {canon_node(a) for a in host_grain} if host_grain else None
    for datasource in datasources:
        ds_node = datasource_node(datasource.identifier)
        out.sources[ds_node] = datasource
        out.facts[ds_node], spelled = _side_facts(
            datasource, environment, canon_node, host_canon, held
        )
        for node, concept in spelled.items():
            out.concepts.setdefault((ds_node, node), concept)
    return out


def _ranked(
    facts: JoinFacts, side_ranks: Mapping[str, int] | None, declared: frozenset[str]
) -> JoinFacts:
    ranks = {
        datasource_node(identifier): rank
        for identifier, rank in (side_ranks or {}).items()
    }
    return replace(facts, side_ranks=_stated_order(ranks, facts, declared))
