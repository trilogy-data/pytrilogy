"""One concept added to the concept graph: its attributes, its lineage
upstreams by derivation and a hub's alternative parents, recursing until
every upstream is a root."""

from collections.abc import Callable, Sequence

from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    AggregateGroupingMode,
    Derivation,
    FunctionType,
    Purpose,
)
from trilogy.core.models.build.concept import BuildConcept, BuildConceptArgs
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import rowset_determinants
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFilterItem,
    BuildFunction,
)
from trilogy.core.models.build.null_reads import null_sensitive
from trilogy.core.models.build.rollups import rollup_reaggregate
from trilogy.core.models.build.rowsets import counted_key, handle_content, rowset_of
from trilogy.core.processing.aggregate_rollup import (
    sourced_arguments,
    sourced_function_arguments,
)
from trilogy.core.processing.discovery_utility import get_upstream_concepts
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
    probe_member_address,
)

from .concept_graph_base import (
    _effective_label,
    _own_concept,
    _resolved,
    _statement_scoped_relation_members,
    _Walk,
    node_id,
    through_renames,
)
from .concept_graph_grains import (
    _known_concepts,
    _node_grains,
    _NodeGrains,
    _relation_crosses_row_shape_barrier,
    _relation_mates,
    _walk_scoped_aggregate_grain_inputs,
)
from .constants import (
    ROW_SHAPE_BARRIER_DERIVATIONS,
    DepthLabel,
    EdgeKind,
)
from .edges import (
    add_edge,
)
from .labels import (
    is_condition_label,
    label_scope,
)
from .models import ConceptAttrs
from .projection import (
    concept_satisfiable,
    defaults_a_member,
    lineage_existence_only,
)
from .union_arms import (
    arm_scope,
    is_union_concept,
    nest_scope,
    union_args,
    union_arm_identities,
)

UpstreamFetcher = Callable[[BuildConcept, BuildEnvironment], list[BuildConcept]]


def _axis_reads(concept: BuildConcept, environment: BuildEnvironment) -> set[str]:
    """The members a scalar reads, a probe standing for its member: a probe is
    padded by the merge, so a scalar over it (`not (r.k is not null)`) reads
    it on the joined rows."""
    out = set()
    for arg in concept.concept_arguments:
        member = (
            probe_member_address(arg.address, environment)
            if is_presence_probe(arg.address)
            else None
        )
        out.add(member or arg.address)
    return out


def classify_depth(
    concept: BuildConcept, label: str, materialized_roots: frozenset[str] = frozenset()
) -> DepthLabel:
    """Tag a concept by its placement role.

    `d1` means "this node was reached via the condition-phase recursion". The
    phase is encoded in the label, so the SELECT and WHERE walks build
    disjoint sub-graphs and a concept that participates in both gets two
    distinct nodes.

    A `materialized_roots` concept is a datasource scan, not a row-shape
    barrier, so it never gets the d0 (barrier) tag."""
    if is_condition_label(label):
        return DepthLabel.D1
    if (
        concept.address not in materialized_roots
        and concept.derivation in ROW_SHAPE_BARRIER_DERIVATIONS
    ):
        return DepthLabel.D0
    return DepthLabel.STAR


def _lineage_args(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """The default: concepts the lineage's expression directly consumes. An
    aggregate the statement re-aggregates from a partial consumes that partial
    (`BuildEnvironment.partial_sources`)."""
    return [
        _resolved(p, environment)
        for p in sourced_arguments(concept, environment.partial_sources)
    ]


def _upstream_default(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """Lineage args minus existence-only ones (a semijoin RHS), which get a
    side-channel `existence` edge instead (see `build_concept_graph`)."""
    existence_only = lineage_existence_only(concept)
    return [
        c
        for c in _lineage_args(concept, environment)
        if c.address not in existence_only
    ]


def _upstream_labels(
    concept: BuildConcept,
    upstreams: list[BuildConcept],
    label: str,
    environment: BuildEnvironment,
) -> list[str]:
    """The label each upstream is walked under. A UNION's arguments each open
    their own arm scope (see `union_arms`), nested under the union's scope;
    every other derivation hands its recursion label down unchanged."""
    if not is_union_concept(concept):
        return [label] * len(upstreams)
    scope = label_scope(label)
    by_address = {
        arg.address: nest_scope(scope, arm_scope(identity))
        for arg, identity in zip(
            union_args(concept), union_arm_identities(concept, environment)
        )
    }
    return [by_address.get(upstream.address, label) for upstream in upstreams]


def _upstream_aggregate(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """AGGREGATE: lineage args plus row-identity concepts of each function
    arg (property keys, rowset grain). Stops at inner aggregate boundaries
    via `_walk_aggregate_grain_inputs`.

    An arg that is itself an inner aggregate (`avg(daily_rides) by
    start_station.id`, daily_rides = `count(...) by ride_date`) contributes its
    OUTPUT grain (ride_date) as a row-level input: that grain key is the join
    bridge between the outer aggregate's grouping dimension (start_station.id)
    and the inner aggregate's value. Without it the dimension is row-sourced
    alone and the input merge cross-joins ON 1=1. Mirrors `_aggregate_input_grain`
    (which already includes it) so the graph edges and the computed input grain
    agree."""
    # A grand-total (`by *`) aggregate's grouping key is the abstract
    # `__preql_internal.all_rows` marker. It is a single-row cross-join marker,
    # never a real sourced column; demanding it forces the input scan to
    # project `1 as __preql_internal.all_rows` and the consumer to INNER JOIN on
    # it instead of cross-joining ON 1=1.
    base = [
        c for c in _lineage_args(concept, environment) if c.address != ALL_ROWS_ADDRESS
    ]
    if isinstance(concept.lineage, BuildAggregateWrapper):
        for arg in sourced_function_arguments(concept, environment.partial_sources):
            # a rowset member inside an inline expression (`sum(rs.a * rs.b)`)
            # is read at its rowset's identity, as a bare one is
            if isinstance(arg, BuildConceptArgs) and not isinstance(arg, BuildConcept):
                for sub in arg.concept_arguments:
                    if sub.derivation == Derivation.ROWSET:
                        base.extend(
                            _walk_scoped_aggregate_grain_inputs(
                                concept, sub, environment
                            )
                        )
            if isinstance(arg, BuildConcept):
                grain_inputs = _walk_scoped_aggregate_grain_inputs(
                    concept, arg, environment
                )
                if grain_inputs:
                    base.extend(grain_inputs)
                elif arg.derivation == Derivation.AGGREGATE and arg.grain:
                    # The arg is itself an inner aggregate; its output grain is the
                    # join bridge (see docstring). A non-aggregate arg's grain is
                    # NOT added; its own row identity already flows via the walk.
                    base.extend(_known_concepts(arg.grain.components, environment))
    return base


def _upstream_filter(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """FILTER: lineage args plus property keys of the filtered concept
    (matches `resolve_filter_parent_concepts`). A filter over a property
    needs the property's keys to keep the row stream identifiable."""
    base = _upstream_default(concept, environment)
    if isinstance(concept.lineage, BuildFilterItem):
        direct_parent = concept.lineage.content
        if (
            isinstance(direct_parent, BuildConcept)
            and direct_parent.purpose in (Purpose.PROPERTY, Purpose.METRIC)
            and direct_parent.keys
        ):
            base += _known_concepts(direct_parent.keys, environment)
    return base


def _grain_concepts(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    if not concept.grain:
        return []
    return _known_concepts(concept.grain.components, environment)


def _window_aggregate_grain_keys(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """Grain keys of every aggregate in the window's argument closure.

    A window preserves its argument's grain row-for-row. When an argument is
    (or rides, through BASIC expressions, on top of) an aggregate at its own
    group grain, every grain key of that aggregate must be a window parent;
    otherwise a dropped key forces a join-back on (kept_key, aggregate_value),
    which is non-unique and NULL-bearing for ROLLUP subtotal/total rows. Walks
    transitively through BASIC args and stops at each aggregate boundary (a
    nested aggregate already collapsed its own upstream)."""
    extras: list[BuildConcept] = []
    seen: set[str] = set()
    stack = list(_lineage_args(concept, environment))
    while stack:
        arg = stack.pop()
        if arg.address in seen:
            continue
        seen.add(arg.address)
        if arg.derivation == Derivation.AGGREGATE:
            extras.extend(_known_concepts(arg.grain.components, environment))
            continue  # stop at the aggregate boundary
        if arg.derivation == Derivation.BASIC and arg.lineage is not None:
            stack.extend(
                _resolved(p, environment) for p in arg.lineage.concept_arguments
            )
    return extras


def _upstream_window(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """WINDOW: lineage args, the grain keys of any aggregate in the argument
    closure, plus the window's own grain components and keys (matches
    `resolve_window_parent_concepts`)."""
    return (
        _lineage_args(concept, environment)
        + _window_aggregate_grain_keys(concept, environment)
        + _grain_concepts(concept, environment)
        + _known_concepts(concept.keys or (), environment)
    )


def _upstream_subselect(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """SUBSELECT: lineage args plus grain components (matches
    `resolve_subselect_parent_concepts`)."""
    return _lineage_args(concept, environment) + _grain_concepts(concept, environment)


_UPSTREAM: dict[Derivation, UpstreamFetcher] = {
    Derivation.AGGREGATE: _upstream_aggregate,
    Derivation.FILTER: _upstream_filter,
    Derivation.WINDOW: _upstream_window,
    Derivation.SUBSELECT: _upstream_subselect,
}


def upstream_concepts(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """Every concept the graph walks from `concept`: its lineage arguments and
    the row identities, grain keys and partition keys its derivation reads."""
    return list(
        _UPSTREAM.get(concept.derivation, _upstream_default)(concept, environment)
    )


def renamed_coalescing_relation(
    concept: BuildConcept, environment: BuildEnvironment
) -> list[BuildConcept]:
    """The `union join` relation a pure rename (through any chain of renames)
    projects, every member of it; empty for anything else."""
    if not (
        isinstance(concept.lineage, BuildFunction)
        and concept.lineage.operator == FunctionType.ALIAS
    ):
        return []
    coalescing = environment.domain_graph.coalescing_relation_members()
    sources = {c.address for c in through_renames([concept])} & coalescing
    relation = set().union(
        *({s} | (_relation_mates(s, environment) & coalescing) for s in sources)
    )
    return [
        c
        for address in sorted(relation)
        if (c := _own_concept(address, environment)) is not None
    ]


def _aggregate_distinct_rewritable(
    concept: BuildConcept,
    datasources: Sequence[BuildDatasource],
    input_grain: frozenset[str],
    out_grain: frozenset[str],
) -> bool:
    """True for a COUNT whose argument's VALUE is the key that carries the
    aggregate's residual input grain: `count(order_id) by item` or
    `count(order_id ? cond) by item`. Counting a key means counting at the
    key's grain, so the dedup its coarser input stream would perform is
    exactly DISTINCT on the counted value, so the bucket may instead share a
    finer-grain sibling stream and render COUNT(DISTINCT ...).

    A key with a HOME datasource (a table whose grain is exactly that key) is
    never rewritable: its count population is that table's full key set, while
    a sibling fact stream only carries the key values present in the fact
    (`count(user_id)` beside post-fact sums must still count post-less
    users). A sibling whose stream binds the key partially is refused at the
    fold (`ConceptAttrs.aggregate_partial_keys`)."""
    content = counted_key(concept)
    if content is None:
        return False
    if input_grain - out_grain != frozenset({content.address}):
        return False
    content_identities = {content.address, *content.pseudonyms}
    return not any(
        set(datasource.grain.components) <= content_identities
        and datasource.grain.components
        for datasource in datasources
    )


def _aggregate_partial_keys(
    concept: BuildConcept, datasources: Sequence[BuildDatasource]
) -> frozenset[str]:
    """Keys a datasource binding one of `concept`'s inputs marks `~`: a row
    stream read for it may carry only a subset of their values. A partition's
    `complete where` partiality is not one; the covering union heals it."""
    upstream = get_upstream_concepts(concept)
    return frozenset(
        address
        for datasource in datasources
        if upstream & {c.address for c in datasource.output_concepts}
        for partial in datasource.column_level_partial_concepts
        for address in (partial.address, *partial.pseudonyms)
    )


def _derivable_pseudonym_origins(
    concept: BuildConcept,
    environment: BuildEnvironment,
    datasource_addresses: frozenset[str],
) -> list[BuildConcept]:
    """All derivable pseudonym origins of an unsourceable bare key (ROOT, no
    lineage, bound by no datasource), deterministically ordered by address.

    The typical case is a struct field reached through an unnest:
    `unnest_array.a` parses to the bare key `local.a`, which no datasource binds
    directly; it is only reachable as `attr_access(unnest(array_struct), a)`.
    Swap the bare key for that attr-access origin so the graph walks
    attr_access -> unnest -> datasource instead of dead-ending on a ROOT leaf
    with no source.

    A field name can resolve to MORE THAN ONE origin: two struct arrays both
    exposing `a` leave `local.a` with pseudonyms `{x.a, y.a}`, each its own
    attr-access origin. They are equivalent columns but live over different
    sources, so the caller must pick a *satisfiable* one rather than commit to
    an arbitrary (hash-ordered) pseudonym."""
    if concept.derivation != Derivation.ROOT or concept.lineage is not None:
        return []
    if concept.address in datasource_addresses:
        return []
    # Recursion is bounded: each origin has a lineage, so re-entry on it
    # returns [].
    return environment.merge_origins(concept)


def _resolve_pseudonym_origin(
    concept: BuildConcept,
    environment: BuildEnvironment,
    datasource_addresses: frozenset[str],
) -> BuildConcept | None:
    """Pick the origin the graph should substitute for an unsourceable bare key.

    Among the candidate origins, prefer one whose lineage actually bottoms out
    at a datasource (`concept_satisfiable` against the bound addresses); the
    alternatives are equivalent columns over sources that may not exist in this
    environment. Falling back to the first candidate when none is satisfiable
    keeps the failure loud (a downstream `NoDatasourceException` rather than a
    silent drop). Selection is deterministic (origins are address-sorted), so
    a multi-origin key plans the same way regardless of set iteration
    order."""
    candidates = _derivable_pseudonym_origins(
        concept, environment, datasource_addresses
    )
    if not candidates:
        return None
    for origin in candidates:
        if concept_satisfiable(origin, set(datasource_addresses)):
            return origin
    return candidates[0]


def _alternative_origins(
    concept: BuildConcept,
    environment: BuildEnvironment,
    datasource_addresses: frozenset[str],
) -> list[BuildConcept]:
    """Derivable origins at a DIFFERENT address than the bare key: the genuine
    alternatives that warrant a hub (`local.a` via `uA.a` OR `uB.a`).

    A same-address origin (a merge leaves `local.first_parent` a bare ROOT key
    whose origin is the RECURSIVE concept at the same address) is a
    *promotion*, not an alternative: it is handled by in-place substitution,
    never a hub, so it is excluded here."""
    return [
        o
        for o in _derivable_pseudonym_origins(
            concept, environment, datasource_addresses
        )
        if o.address != concept.address
    ]


def _rowset_key_handles(
    concept: BuildConcept,
    upstreams: list[BuildConcept],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """The handles a BASIC over a rowset's handles is keyed on and does not
    already read: a row derivation of the rowset reads them, so the boundary
    exposes the grain the value is computed at."""
    if concept.derivation != Derivation.BASIC or not concept.keys:
        return []
    read_rowsets = {rowset_of(u) for u in upstreams} - {None}
    upstream_addrs = {u.address for u in upstreams}
    out: list[BuildConcept] = []
    for key in sorted(concept.keys - upstream_addrs):
        handle = environment.concepts.get(key)
        if handle is not None and rowset_of(handle) in read_rowsets:
            out.append(handle)
    return out


def _binding_determinants(
    address: str, datasources: Sequence[BuildDatasource]
) -> tuple[frozenset[str], ...]:
    return tuple(
        sorted(
            {
                ds.row_determinants
                for ds in datasources
                if ds.row_determinants
                and address not in ds.row_determinants
                and any(c.concept.address == address for c in ds.columns)
            },
            key=sorted,
        )
    )


def _grain_pin_anchors(concept: BuildConcept) -> frozenset[str]:
    lineage = concept.lineage
    if not (
        isinstance(lineage, BuildFunction)
        and lineage.operator == FunctionType.GRAIN_PIN
    ):
        return frozenset()
    return frozenset(
        arg.address for arg in lineage.arguments[1:] if isinstance(arg, BuildConcept)
    )


def _node_boundary(concept: BuildConcept, environment: BuildEnvironment) -> str | None:
    """The rowset boundary a concept node is planned inside: a handle's own
    rowset, and the two non-handles only a boundary can compute.

    Every handle of one rowset shares a row population (the rowset is one
    sub-query, planned in full by `gen_rowset`), so the rowset grouping rule
    buckets them into one boundary group, multiselect (merge/align) rowsets
    included: their arms and any cross-arm HAVING resolve inside
    `resolve_rowset`, and a per-grain split would leave FINAL unable to
    source the rest. A demanded multiselect/union OUTPUT (the ORDER BY carry
    of a union column the select groups away) has no source of its own but
    the boundary wrapping it. A presence probe over a ROWSET member is
    computed inside the member's boundary, before the merge reads the member
    as the fused coalesce (never NULL)."""
    if (name := rowset_of(concept)) is not None:
        return name
    if concept.derivation in (Derivation.TVF_UNION, Derivation.MULTISELECT):
        return next(
            (
                name
                for handle in environment.concepts.values()
                if (content := handle_content(handle)) is not None
                and content.address == concept.address
                and (name := rowset_of(handle)) is not None
            ),
            None,
        )
    if is_presence_probe(concept.address):
        member = probe_member_address(concept.address, environment)
        return environment.rowset_of(member) if member else None
    return None


def _add_concept(concept: BuildConcept, walk: _Walk, label: str = "") -> None:
    """Walk lineage from a concept toward its roots, under a fixed label.

    The label encodes (scope, phase): scope is "" for the outer query / the
    rowset name for rowset internals; phase is "blank" by default, or
    "condition" via the ``@condition`` suffix. The same concept reached from
    the SELECT walk and from the WHERE walk thus lands in two separate nodes
    (the WHERE one is d1, the SELECT one keeps its derivation-driven label);
    the depth falls out of the label.

    A concept in `materialized_roots` is treated as a ROOT leaf: its lineage is
    not walked (a datasource materializes it directly), and its node carries
    `derivation=ROOT` so the group graph buckets it into a datasource scan.

    A concept in `pinned_probes` (a presence probe over a datasource-bound
    key-group member) also carries `derivation=ROOT` (it must be computed on
    its member's own scan, so it belongs in the ROOT bucket where `plan_source`
    pins it per side) but its lineage IS walked: the probe's argument is the
    group's axis key, which the plan still needs as the join spine."""
    alternatives = _alternative_origins(
        concept, walk.environment, walk.datasource_addresses
    )
    use_hub = len(alternatives) >= 2
    if not use_hub:
        # 0 or 1 genuine alternative: substitute the (satisfiable) origin in
        # place. A same-address origin (recursive-merge demotion) and a single
        # struct-field arm both take this path: no hub, no resolution pass.
        concept = _resolved_origin(concept, walk)
    eff_label = _effective_label(concept, label, walk.root_like)
    nid = node_id(eff_label, concept.address)
    if nid in walk.graph:
        return
    is_materialized_root = concept.address in walk.materialized_roots
    grains = _node_grains(concept, walk, is_materialized_root)
    walk.graph.add_node(nid)
    walk.attrs[nid] = _concept_attrs(
        concept, eff_label, grains, is_materialized_root, walk
    )
    # Materialized root: a datasource provides this concept directly (a
    # precomputed/summary table), so stop here exactly like a ROOT leaf;
    # walking its lineage would re-derive it from base instead.
    if is_materialized_root:
        return
    # Rowset boundary: a ROWSET concept is the outer's "handle" on a
    # sub-query. From the outer graph's perspective it's a leaf; the actual
    # lineage lives inside the rowset's inner select, planned separately.
    # Stopping here is what prevents an outer BASIC group from absorbing the
    # rowset's internal BASIC computations and forming a group-level cycle.
    if concept.derivation == Derivation.ROWSET:
        return
    if use_hub:
        _add_alternatives(concept, alternatives, nid, walk, label)
        return
    upstreams = [
        read
        for upstream in _lineage_upstreams(concept, grains, walk.environment)
        for read in _row_inputs(concept, upstream, walk)
    ]
    upstream_labels = _upstream_labels(concept, upstreams, label, walk.environment)
    for upstream, upstream_walk_label in zip(upstreams, upstream_labels):
        upstream = _upstream_origin(upstream, walk)
        _add_concept(upstream, walk, upstream_walk_label)
        add_edge(
            walk.graph,
            walk.edges,
            walk.node_of(upstream, upstream_walk_label),
            nid,
            EdgeKind.LINEAGE,
        )


def _row_inputs(
    concept: BuildConcept, upstream: BuildConcept, walk: _Walk
) -> Sequence[BuildConcept]:
    """What the plan reads for `upstream`: itself, or for an argument the
    aggregate `concept` computes (`defaults_a_member`) what that reads. One the select
    shows, by any name, is computed for it."""
    if (
        not isinstance(concept.lineage, BuildAggregateWrapper)
        or upstream not in concept.lineage.function.arguments
        or not defaults_a_member(upstream, walk.environment)
        or upstream
        in through_renames(_known_concepts(walk.row_dimensions, walk.environment))
    ):
        return [upstream]
    assert upstream.lineage is not None
    return upstream.lineage.concept_arguments


def _add_alternatives(
    concept: BuildConcept,
    alternatives: list[BuildConcept],
    nid: str,
    walk: _Walk,
    label: str,
) -> None:
    """Multiple distinct derivable origins: emit each as a mutually-exclusive
    ALTERNATIVE parent of this bare-key hub (`local.a` reachable via `uA.a` OR
    `uB.a`). `resolve_alternatives` (run before the group graph) keeps the
    cheapest satisfiable arm and contracts the hub away, so every downstream
    pass sees a single ordinary lineage parent."""
    for origin in alternatives:
        _add_concept(origin, walk, label)
        add_edge(
            walk.graph,
            walk.edges,
            walk.node_of(origin, label),
            nid,
            EdgeKind.LINEAGE,
            alt_group=concept.address,
        )


def _upstream_origin(upstream: BuildConcept, walk: _Walk) -> BuildConcept:
    """Substitute here too so the edge wires to the origin's node (the
    recursive call adds the origin, not the bare key); otherwise the bare key
    gets an implicit graph node with no attrs entry. A genuine
    multi-alternative upstream is left as the bare key: its recursion builds
    the hub, and the edge wires to that hub."""
    alternatives = _alternative_origins(
        upstream, walk.environment, walk.datasource_addresses
    )
    if len(alternatives) < 2:
        return _resolved_origin(upstream, walk)
    return upstream


def _resolved_origin(concept: BuildConcept, walk: _Walk) -> BuildConcept:
    return (
        _resolve_pseudonym_origin(concept, walk.environment, walk.datasource_addresses)
        or concept
    )


def _concept_attrs(
    concept: BuildConcept,
    eff_label: str,
    grains: _NodeGrains,
    is_materialized_root: bool,
    walk: _Walk,
) -> ConceptAttrs:
    datasources = walk.datasources
    aggregate_input_grain = grains.aggregate_input
    reaggregated = grains.reaggregated
    lineage = concept.lineage
    return ConceptAttrs(
        address=concept.address,
        label=eff_label,
        derivation=(
            Derivation.ROOT
            if is_materialized_root
            or concept.address in walk.pinned_probes | walk.scan_computed
            else concept.derivation
        ),
        purpose=concept.purpose,
        granularity=concept.granularity,
        depth_label=classify_depth(concept, eff_label, walk.root_like),
        grain_components=grains.out,
        grouping_mode=_grouping_mode(concept, is_materialized_root, walk.environment),
        boundary=_node_boundary(concept, walk.environment),
        aggregate_input_grain=aggregate_input_grain,
        aggregate_distinct_rewritable=(
            bool(aggregate_input_grain)
            and not reaggregated
            and _aggregate_distinct_rewritable(
                concept, datasources, aggregate_input_grain, grains.out
            )
        ),
        aggregate_partial_keys=(
            _aggregate_partial_keys(concept, datasources)
            if aggregate_input_grain
            else frozenset()
        ),
        counted_key=(
            counted.address
            if not reaggregated and (counted := counted_key(concept))
            else None
        ),
        aggregate_operator=(
            (rollup_reaggregate(concept) if reaggregated else lineage.function.operator)
            if isinstance(lineage, BuildAggregateWrapper)
            else None
        ),
        fixed_grain=isinstance(lineage, BuildAggregateWrapper)
        and not lineage.grain_inherited,
        grain_pin_anchors=_grain_pin_anchors(concept),
        keys=frozenset(concept.keys or set()),
        binding_determinants=_binding_determinants(concept.address, datasources)
        + rowset_determinants(walk.environment, concept.address),
        pseudonyms=frozenset(concept.pseudonyms),
        is_rename=isinstance(lineage, BuildFunction)
        and lineage.operator == FunctionType.ALIAS,
    )


def _grouping_mode(
    concept: BuildConcept, is_materialized_root: bool, environment: BuildEnvironment
) -> AggregateGroupingMode | None:
    """The aggregate's grouping mode (STANDARD / ROLLUP / CUBE /
    GROUPING_SETS), so downstream group-partitioning can split distinct modes
    into their own buckets: two AGGREGATEs sharing grain but using different
    grouping modes need separate CTEs (one emits GROUP BY, the other GROUP BY
    ROLLUP)."""
    if is_materialized_root or not isinstance(concept.lineage, BuildAggregateWrapper):
        return None
    grouping = environment.pass_of(concept)
    return grouping.mode if grouping is not None else AggregateGroupingMode.STANDARD


def _lineage_upstreams(
    concept: BuildConcept, grains: _NodeGrains, environment: BuildEnvironment
) -> list[BuildConcept]:
    """Per-derivation upstream fetcher (see `_UPSTREAM`): everything the
    fetcher returns is a real lineage dependency; the concept's input CTE has
    to contain it for this node to render correctly. An aggregate's grain keys
    aren't optional metadata; they're what keeps row identity intact through
    the SUM. Same story for window partition keys and filter property keys.
    So every fetcher result gets a lineage edge, not just
    `concept_arguments`."""
    upstreams = upstream_concepts(concept, environment)
    upstreams.extend(_rowset_key_handles(concept, upstreams, environment))
    if (
        concept.derivation == Derivation.BASIC
        and environment.scoped_join_key_groups
        and not is_presence_probe(concept.address)
    ):
        _extend_axis_upstreams(concept, grains.out, upstreams, environment)
    # The `union join` axis an aggregate's input pairs on is read from every
    # side, so each side's scan parents the aggregate.
    upstream_addrs = {u.address for u in upstreams}
    upstreams.extend(
        _known_concepts(grains.coalesced_axis - upstream_addrs, environment)
    )
    return upstreams


def _extend_axis_upstreams(
    concept: BuildConcept,
    out_grain: frozenset[str],
    upstreams: list[BuildConcept],
    environment: BuildEnvironment,
) -> None:
    """A BASIC whose grain is the coalesced axis of a rowset-crossing
    preserving relation reads the COMPLETED axis row: a null-sensitive scalar
    (`coalesce(web.qty, 0) + ...`) computed on only the sides it reads gets
    NULL-padded by the merge above instead of evaluating on the padded row (a
    customer present on one side only comes back NULL, not 0). Wire the axis
    member itself as an upstream so the axis-owning boundary parents this
    group and the completion merge sits below the computation.

    A pure rename needs the same upstream for a different reason: it projects
    to its alias alone, so the axis its source binds never reaches the FINAL
    merge and that join goes keyless (`select rs.k, dim.attr as a subset join
    rs.k = dim.key`). A presence probe reads its own side's member, never the
    axis."""
    upstream_addrs = {u.address for u in upstreams}
    scoped = _statement_scoped_relation_members(environment)
    # Under a `union join` every side null-extends, so a NULL-absorbing
    # scalar, or one reading a member (the coalesced axis: `upper(r.k)` on a
    # row of `t` alone), reads the axis from each side.
    coalescing = environment.domain_graph.coalescing_relation_members()
    reads = _axis_reads(concept, environment) & coalescing
    if not null_sensitive(concept) and not reads:
        coalescing = set()
    for addr in sorted((out_grain | reads) & scoped):
        if not _relation_crosses_row_shape_barrier(addr, environment):
            continue
        relation = {addr} | (
            _relation_mates(addr, environment) & coalescing
            if addr in coalescing
            else set()
        )
        for member in sorted(relation - upstream_addrs):
            axis = environment.concepts.get(member)
            if axis is not None:
                upstreams.append(axis)
                upstream_addrs.add(member)
    # A rename of a `union join` member is the coalesced axis, as the bare
    # member is; its build grain is empty (the alias collapses onto the
    # member), so the axis is read off its source, from every side.
    upstreams.extend(
        c
        for c in renamed_coalescing_relation(concept, environment)
        if c.address not in upstream_addrs
    )
