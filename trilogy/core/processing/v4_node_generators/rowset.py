"""ROWSET generator: the boundary node projecting a rowset's inner select."""

from dataclasses import dataclass, field

from trilogy.constants import logger
from trilogy.core.enums import Derivation
from trilogy.core.models.author.lineage import MultiSelectLineage, SelectLineage
from trilogy.core.models.build.concept import BuildConcept, BuildGrain
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildRowsetItem,
    BuildSelectLineage,
)
from trilogy.core.models.build.rowsets import body_address, handle_content, rowset_of
from trilogy.core.processing.discovery_utility import LOGGER_PREFIX, depth_to_prefix
from trilogy.core.processing.node_generators.presence_probe import (
    is_presence_probe,
    probe_member_address,
)
from trilogy.core.processing.nodes import RowsetNode, StrategyNode
from trilogy.core.processing.nodes.base_node import nullability_aliases
from trilogy.core.processing.v4_helper.history import V4History

from .condition_sources import (
    inject_condition_at_node,
    lookup_plan,
    resolve_row_sources,
)
from .nested_select import NestedPlan, plan_nested_select


def gen_rowset(
    outputs: list[BuildConcept],
    parents: list[StrategyNode],
    environment: BuildEnvironment,
    conditions: BuildWhereClause | None = None,
    *,
    history: V4History,
    depth: int = 0,
) -> StrategyNode | None:
    """Boundary node for a rowset reference. The rowset's inner select is a
    self-contained sub-query, so, like ROOT, this generator plans the inner
    recursively instead of consuming `parents`. A ROWSET concept is a leaf of
    the concept graph, so the group graph normally hands none; the rare
    parent (a non-handle concept bucketed alongside the handles) is logged
    rather than silently dropped. Enrichment joins back to the outer query are
    handled by the outer group graph / FINAL merge, not here."""
    if not outputs:
        return None
    if parents:
        logger.info(
            f"{depth_to_prefix(depth)}{LOGGER_PREFIX} rowset boundary for "
            f"{[o.address for o in outputs]} discards "
            f"{len(parents)} group-graph parent(s): "
            f"{[[o.address for o in p.output_concepts] for p in parents]}"
        )
    return resolve_rowset(
        outputs, environment, depth=depth, history=history, conditions=conditions
    )


@dataclass
class _Boundary:
    """The boundary's outputs as they accumulate: every handle once, paired
    with the produced body column that backs it. A presence probe or a derived
    relation member has no backing column; it renders inline off the handles
    already exposed."""

    handles: list[BuildConcept] = field(default_factory=list)
    inputs: list[BuildConcept] = field(default_factory=list)
    hidden: set[str] = field(default_factory=set)
    addresses: set[str] = field(default_factory=set)

    def __contains__(self, address: str) -> bool:
        return address in self.addresses

    def add(
        self,
        handle: BuildConcept,
        source: BuildConcept | None = None,
        hidden: bool = False,
    ) -> None:
        if handle.address in self.addresses:
            return
        self.addresses.add(handle.address)
        self.handles.append(handle)
        if source is not None:
            self.inputs.append(source)
        if hidden:
            self.hidden.add(handle.address)


def _rowset_handles(
    environment: BuildEnvironment, derived: list[str]
) -> list[BuildConcept]:
    """Candidate concepts for a rowset's handle addresses, own address only.

    A scoped-merge collapse can store the CANONICAL it substituted for a
    handle under the handle's address (a different concept, a different
    address); the authored handle then survives only in `alias_origin_lookup`.
    Both spellings of one address are offered, in that order, and the caller's
    filters decide."""
    origins = {c.address: c for c in environment.alias_origin_lookup.values()}
    handles: list[BuildConcept] = []
    for addr in derived:
        stored = environment.concepts.get(addr)
        if stored is not None and stored.address == addr:
            handles.append(stored)
        origin = origins.get(addr)
        if origin is not None and origin is not stored:
            handles.append(origin)
    return handles


def _probed_member_handle(
    outputs: list[BuildConcept], environment: BuildEnvironment
) -> BuildConcept | None:
    """The rowset handle a presence probe among `outputs` pins, for a
    probe-only demand (the presence-count shape: the boundary's sole contract
    output is a member's presence probe). The obligation pass materializes the
    member alongside the probe."""
    for concept in outputs:
        if not is_presence_probe(concept.address):
            continue
        member_addr = probe_member_address(concept.address, environment)
        member = environment.concepts.get(member_addr) if member_addr else None
        if rowset_of(member) is not None:
            return member
    return None


def _body_grain_handles(
    built: BuildSelectLineage, derived: list[str], environment: BuildEnvironment
) -> list[BuildConcept] | None:
    """A select body's grain in its handles, however few the query demands: a
    demanded subset is no row identity, and claiming one lets a downstream
    aggregate skip deduplicating to its own grain. None when a grain column
    has no handle."""
    by_body: dict[str, BuildConcept] = {}
    for address in sorted(derived):
        handle = environment.concepts.get(address)
        if handle is not None and (body := body_address(handle)) is not None:
            by_body.setdefault(body, handle)
    grain = built.grain.components
    if not grain or not grain <= by_body.keys():
        return None
    return [by_body[c] for c in sorted(grain)]


def _fans_subset_join(
    built: BuildSelectLineage | BuildMultiSelectLineage,
    derived: list[str],
    read: list[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """A `subset join` never changes the grain: a rowset on either side of one
    contributes rows at its join keys plus the columns the query reads, so a
    body not unique on those must dedup. A select is unique on its grain; a
    multiselect only on its full output (a UNION ALL's includes its arm key)."""
    members = {
        a for pair in environment.domain_graph.declared_subset_pairs() for a in pair
    }
    if not members.intersection(derived):
        return False
    read_addresses = {h.address for h in read}
    if isinstance(built, BuildMultiSelectLineage):
        return not set(derived) <= read_addresses
    bodies = {b for h in read if (b := body_address(h)) is not None}
    return not built.grain.components <= bodies


def _target_handles(
    outputs: list[BuildConcept], environment: BuildEnvironment
) -> list[BuildConcept] | None:
    """The rowset handles among `outputs`, else the member a probe-only demand
    pins; None for a bucket of plain roots."""
    rowset_outputs = [o for o in outputs if rowset_of(o) is not None]
    if rowset_outputs:
        return rowset_outputs
    probed = _probed_member_handle(outputs, environment)
    return None if probed is None else [probed]


def _handed_spans(
    history: V4History, name: str, environment: BuildEnvironment
) -> tuple[frozenset[str], frozenset[str]]:
    """The body spans and handle spans of the regions this boundary is built
    not to extend.

    This boundary is built not to extend a span another group owns (the
    rowset's own region domain, reading the padded body beside it), nor one
    of a region the reading statement never demands (its rows are not rows
    of that statement, and a body extending them would hand them up as a
    row source): the body is planned for it without those regions' rows,
    in its spelling.
    The same regions in this plan's spelling are handed over: the boundary
    holds their members only where the solid rows bound them, and what a
    region held elsewhere carries likewise (`MergeNode._declined_partials`)."""
    witness = history.read_rowset_witness(name)
    handed = (
        witness.regions_within(environment.span_scope.declined)
        if witness is not None
        else []
    )
    owned = frozenset().union(*(r.body_spans for r in handed))
    owned_handles: frozenset[str] = frozenset().union(*(r.spans for r in handed))
    return owned, owned_handles


def _produced(
    inner_node: StrategyNode, outputs: list[BuildConcept]
) -> dict[str, BuildConcept]:
    """The inner producer's usable outputs by address, re-exposing on it any
    demanded content a coalescing scoped join left only as a pseudonym.

    Usable (non-hidden) outputs only: a hidden inner column (a grain key the
    inner FINAL masked) has no source-map entry in the rendered CTE, so a
    boundary input mapped to it dangles at render time.
    A coalescing scoped join (`full`/`subset`/`union`) collapses the join-key
    group (`a.aid = b.bid`) onto ONE canonical body column, leaving the
    authored side only as a pseudonym of that canonical, so a demanded
    handle's content (`a.aid`) has no produced entry of its own. Re-expose
    the content on the inner producer (sourced off the canonical column via
    the pseudonym) so the boundary can materialize the handle."""
    produced = {o.address: o for o in inner_node.usable_outputs}
    produced_by_pseudonym: dict[str, BuildConcept] = {}
    for out in produced.values():
        for pseudonym in out.pseudonyms:
            produced_by_pseudonym.setdefault(pseudonym, out)
    coalesced: dict[str, BuildConcept] = {}
    for demanded_handle in outputs:
        content = handle_content(demanded_handle)
        if content is None:
            continue
        if content.address not in produced and content.address in produced_by_pseudonym:
            coalesced.setdefault(content.address, content)
    if coalesced:
        inner_node.add_output_concepts(list(coalesced.values()))
        produced.update(coalesced)
    return produced


def _add_handles(
    boundary: _Boundary,
    candidates: list[BuildConcept],
    derived: list[str],
    produced: dict[str, BuildConcept],
    exposed: set[str],
) -> None:
    """Expose the demanded (or condition-read) handles plus any rowset-derived
    handle that carries a PSEUDONYM: a cross-rowset merge (`merge X.a into
    Y.b`) links its two boundaries on the merged keys via the
    canonical-pseudonym map in `get_node_joins`, and those keys are rarely
    selected by the outer query, so projecting only the demanded handles would
    drop them and the FINAL merge would degrade to a `1=1` cross product.
    Pseudonyms are exactly what a `merge into` produces, so they single out
    the join keys without over-projecting unrelated internals; a
    rowset-wrapped multiselect's bare align inputs (no pseudonyms) must NOT
    leak out, or the outer FINAL has an output no parent can source.

    Demanded handles come first so they win ties; a demanded handle of ANOTHER
    rowset (a deferred WHERE's arg exposed through a scoped relation) is not
    one of `derived` and is skipped."""
    for handle in candidates:
        content = handle_content(handle)
        if handle.address in boundary or handle.address not in derived:
            continue
        if content is None or content.address not in produced:
            continue
        if handle.address not in exposed and not handle.pseudonyms:
            continue
        boundary.add(handle, produced[content.address])


def _add_align_arms(
    boundary: _Boundary,
    built: BuildSelectLineage | BuildMultiSelectLineage,
    produced: dict[str, BuildConcept],
) -> None:
    """A rowset wrapping a multiselect: an aligned handle's content is the
    multiselect concept, which the renderer resolves via `find_source`; it
    needs the per-arm concepts in the SAME CTE's outputs. They're not handles,
    so carry them as HIDDEN outputs of this boundary; the aligned value is then
    materialized here and outer CTEs just reference the column."""
    if not isinstance(built, BuildMultiSelectLineage):
        return
    for item in built.align.items:
        for arm in item.concepts:
            if arm.address in produced and arm.address not in boundary:
                boundary.add(produced[arm.address], produced[arm.address], hidden=True)


def _add_multiselect_contents(
    boundary: _Boundary,
    outputs: list[BuildConcept],
    produced: dict[str, BuildConcept],
) -> None:
    """A demanded output that is the inner multiselect's OWN concept rather
    than a handle (a union OUTPUT carrying the ORDER BY of a grouped-away
    union column, tagged to this boundary by the concept graph because
    nothing else can produce it): expose it directly off the inner producer.
    Restricted to multiselect/union derivations, the exact set the concept
    graph tags, so an unrelated unsourceable demand still fails the search
    loudly instead of riding the boundary into a joinless plan."""
    for demanded_content in outputs:
        if (
            demanded_content.derivation
            not in (Derivation.TVF_UNION, Derivation.MULTISELECT)
            or demanded_content.address in boundary
            or rowset_of(demanded_content) is not None
            or demanded_content.address not in produced
        ):
            continue
        content_concept = produced[demanded_content.address]
        boundary.add(content_concept, content_concept)


def _add_presence_probes(
    boundary: _Boundary,
    outputs: list[BuildConcept],
    derived: list[str],
    produced: dict[str, BuildConcept],
    environment: BuildEnvironment,
) -> None:
    """OBLIGATION: a presence probe over one of this rowset's handles must be
    computed HERE, pre-merge; post-merge the member reads as the fused group
    coalesce, never NULL. The probe is a BASIC over the handle, so it
    renders inline in the boundary SELECT once its member handle is
    materialized; expose the member as a hidden output when the outer query
    didn't demand it directly."""
    for probe in outputs:
        if probe.address in boundary or not is_presence_probe(probe.address):
            continue
        member_addr = probe_member_address(probe.address, environment)
        if member_addr is None or member_addr not in derived:
            continue
        member_handle = environment.concepts.get(member_addr)
        if member_handle is None:
            continue
        member_content = handle_content(member_handle)
        if member_addr not in boundary and member_content is not None:
            if member_content.address not in produced:
                continue
            boundary.add(member_handle, produced[member_content.address], hidden=True)
        boundary.add(probe)


def _relation_member(
    member_addr: str, boundary: _Boundary, environment: BuildEnvironment
) -> BuildConcept | None:
    """The derived relation member at `member_addr` this boundary may
    materialize, if it is one."""
    if member_addr in boundary or is_presence_probe(member_addr):
        return None
    member_concept = environment.concepts.get(member_addr)
    if (
        member_concept is None
        # address mismatch = the scoped-merge collapse substituted this
        # member to the other side's derivation; that path owns it
        or member_concept.address != member_addr
        or member_concept.lineage is None
        or rowset_of(member_concept) is not None
    ):
        return None
    return member_concept


def _member_arg_inputs(
    member_concept: BuildConcept,
    boundary: _Boundary,
    derived: list[str],
    produced: dict[str, BuildConcept],
    environment: BuildEnvironment,
) -> list[tuple[BuildConcept, BuildConcept]] | None:
    """The (handle, input) pairs the boundary still needs to compute the
    member; None when an arg is not one of this rowset's produced handles.

    An arg the outer query never demanded is not a handle yet, but if it IS
    one of this rowset's own handles the boundary can still materialize it
    (hidden), which is the only way the derived key gets a producer at all
    (`subset join ftr.ws - 53 = cur.ws` never projects `ftr.ws`; without this
    the completion merge has no axis and cross-joins ON 1=1)."""
    arg_addrs = {a.address for a in member_concept.concept_arguments}
    if not arg_addrs:
        return None
    pending: list[tuple[BuildConcept, BuildConcept]] = []
    for arg_addr in sorted(arg_addrs - boundary.addresses):
        arg_handle = environment.concepts.get(arg_addr)
        arg_content = handle_content(arg_handle)
        if (
            arg_addr not in derived
            or arg_handle is None
            or arg_content is None
            or arg_content.address not in produced
        ):
            return None
        pending.append((arg_handle, produced[arg_content.address]))
    return pending


def _add_relation_members(
    boundary: _Boundary,
    derived: list[str],
    produced: dict[str, BuildConcept],
    subset_sources: set[str],
    environment: BuildEnvironment,
) -> None:
    """OBLIGATION: a DERIVED relation member (`union join cur.wk + 53 = fut.wk`)
    is a BASIC over THIS boundary's handles with no producer group of its
    own; materialize it here so the completion merge can pair it with its
    authored mate instead of cross-joining ON 1=1 (bundling the derived key
    into the rowset body select). OUTER (full/union) relations only: a
    directional (left/subset) relation resolves through the scoped-merge
    collapse, which substitutes the derived key into the other side's grain
    and computes it in a downstream projection; materializing it here too
    displaces that path and widens the authored LEFT to FULL. A directional
    relation's SUBSET SOURCE member is the exception: it pairs by its own
    value (`left join ta.s = nb.s and nb.w = ta.w + 52`, mixed anchors
    composing to FULL), so its own side still materializes it. Side identity
    is structural: every lineage arg must already be a handle of this
    boundary."""
    outer_relation_keys = environment.domain_graph.outer_relation_keys()
    for canonical, members in environment.scoped_join_key_groups.items():
        outer_relation = canonical in outer_relation_keys
        for member_addr in sorted({canonical, *members}):
            if not outer_relation and member_addr not in subset_sources:
                continue
            member_concept = _relation_member(member_addr, boundary, environment)
            if member_concept is None:
                continue
            pending = _member_arg_inputs(
                member_concept, boundary, derived, produced, environment
            )
            if pending is None:
                continue
            for arg_handle, arg_input in pending:
                boundary.add(arg_handle, arg_input)
            boundary.add(member_concept)


def _scoped_partial(
    handles: list[BuildConcept],
    subset_sources: set[str],
    owned_handles: frozenset[str],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """A handle that is a declared-subset SOURCE (`subset join rs.k =
    anchor.k`) spans only the subset side's domain: mark it partial so join
    resolution anchors the complete side and LEFT-joins this boundary instead
    of INNER-narrowing the anchor to the intersection. A ROOT anchor needs it
    too: reading any boundary value beside `customer_id` under `subset join
    rs.cid = customer_id` otherwise drops the customers a filtered body
    misses."""
    scoped_partial = [
        h for h in handles if h.address in subset_sources and rowset_of(h) is not None
    ]
    if owned_handles:
        scoped_partial.extend(
            h
            for h in handles
            if h not in scoped_partial
            and environment.span_scope.carries(h.address, owned_handles)
        )
    return scoped_partial


def _nullable_handles(
    inner_node: StrategyNode, handles: list[BuildConcept]
) -> list[BuildConcept]:
    """Nullability propagates by ADDRESS between nodes, but a rowset handle is
    a new address wrapping its body content; map through the BuildRowsetItem
    content (and pseudonyms) so a `?` column's nullability survives the
    boundary (else a NULL rowset join key stops matching null-safely).
    Every handle, not just the boundary's key-like ones: a non-key property
    becomes a join key the moment split aggregate branches over the same
    boundary rejoin on their GROUP BY keys, where a NULL is a group label
    and a plain `=` drops the whole group. Read off the RESOLVED body: the
    node attribute is a construction-time snapshot without the body's
    outer-join padding (a guest's property NULL through its `~?` key)."""
    base_nullable = {
        alias
        for c in inner_node.resolve().nullable_concepts
        for alias in (c.address, *c.pseudonyms)
    }
    return [h for h in handles if nullability_aliases(h) & base_nullable]


def _boundary_grain(
    built: BuildSelectLineage | BuildMultiSelectLineage,
    derived: list[str],
    read: list[BuildConcept],
    dedup: bool,
    environment: BuildEnvironment,
) -> BuildGrain:
    """Grain over the outer handles: lets the FINAL merge join two rowsets on
    their shared/pseudonym grain key instead of cross-joining when the
    boundary exposes no grain.

    The boundary's rows are at the rowset's FULL identity however few
    outputs the query demands (`union join x = all_combos.b` never projects
    `ch`): the projection does NOT dedup, so stamping the demanded subset
    overclaims uniqueness and a downstream aggregate elides its GROUP BY. A
    select body is identified by its grain in handles; a multiselect, or a
    select whose grain is not among its outputs, by its whole tuple."""
    boundary_grain = BuildGrain.from_concepts(read)
    if dedup:
        return boundary_grain
    full_handles = [
        handle_concept
        for addr in sorted(derived)
        if (handle_concept := environment.concepts.get(addr)) is not None
    ]
    identity = (
        _body_grain_handles(built, derived, environment)
        if isinstance(built, BuildSelectLineage)
        else None
    )
    if identity is not None:
        return BuildGrain.from_concepts(identity)
    if isinstance(built, BuildSelectLineage) and built.grain.abstract:
        # a body with no keys is one row, whatever its columns reduce to
        return BuildGrain()
    if full_handles:
        return BuildGrain.from_concepts(full_handles)
    return boundary_grain


def _apply_conditions(
    node: StrategyNode,
    conditions: BuildWhereClause,
    plan: NestedPlan,
    condition_outputs: list[BuildConcept],
    hidden: set[str],
    history: V4History,
    depth: int,
) -> StrategyNode:
    """A filter the group graph injected at this boundary is a consumer-side
    predicate over the rowset's rows (a multiselect arm's per-arm filter over
    the row-projection rowset it reads). The inner plan didn't apply it (it's
    not part of the rowset's own select), so apply it here over the
    materialized rows. Its memberships are the group graph's to wire."""
    sources = resolve_row_sources(
        node, conditions, plan.environment, plan.graph, history, depth
    )
    return inject_condition_at_node(
        node,
        conditions,
        condition_outputs,
        plan.environment,
        sources,
        grain=node.grain,
        hidden_concepts=hidden,
        planned_pairs=lookup_plan(node, sources),
    )


def resolve_rowset(
    outputs: list[BuildConcept],
    environment: BuildEnvironment,
    depth: int,
    history: V4History,
    conditions: BuildWhereClause | None = None,
) -> StrategyNode | None:
    """Plan a rowset boundary node by recursively planning its inner select
    through v4, then projecting that producer under the outer handle addresses.

    The rowset's inner select is a STATEMENT, not an expression: it carries
    its own WHERE, HAVING, LIMIT and ORDER BY, may carry its own query-scoped
    joins (a different canonical collapse from the outer's) and may nest
    further rowsets. So it is planned the way `get_query_node` plans a
    statement: build its author lineage against the base environment,
    materialize a FRESH build environment + graph for it, plan its outputs +
    WHERE through `search_concepts`, apply the inner HAVING as a
    post-aggregate filter, then re-expose the producer's columns under the
    outer rowset handles. That is why the boundary consumes no group-graph
    parents and why the group graph never descends into a body. Each
    handle is a ROWSET concept whose `lineage.content` is the inner column it
    wraps; the renderer emits the handle as that content, so the boundary is a
    thin projection whose inputs are the content columns the inner producer
    supplies.

    `outputs` are all the same rowset (the rowset grouping rule buckets one
    rowset's handles together), but a recursive nested-rowset search can hand a
    bucket of plain roots here; bail to None so the caller treats it as a
    normal group rather than asserting."""
    rowset_outputs = _target_handles(outputs, environment)
    if rowset_outputs is None:
        return None
    lineage = rowset_outputs[0].lineage
    assert isinstance(lineage, BuildRowsetItem)
    select: SelectLineage | MultiSelectLineage = lineage.rowset.select
    derived = lineage.rowset.derived_concepts
    owned, owned_handles = _handed_spans(history, lineage.rowset.name, environment)
    plan = plan_nested_select(
        select,
        history,
        depth,
        f"rowset {lineage.rowset.name} inner select",
        exclude_derived=derived,
        owned_spans=owned,
        rowset=lineage.rowset,
    )
    if plan is None:
        return None
    demanded = {o.address for o in rowset_outputs}
    condition_row_addresses = _condition_row_addresses(conditions)
    boundary = _fill_boundary(
        plan,
        outputs,
        rowset_outputs,
        derived,
        demanded | condition_row_addresses,
        environment,
    )
    node = _rowset_node(plan, boundary, derived, owned_handles, environment, depth)
    if conditions is None:
        return node
    condition_outputs = _condition_outputs(boundary, condition_row_addresses, demanded)
    return _apply_conditions(
        node, conditions, plan, condition_outputs, boundary.hidden, history, depth
    )


def _condition_row_addresses(conditions: BuildWhereClause | None) -> set[str]:
    if conditions is None:
        return set()
    return {c.address for c in conditions.row_arguments}


def _condition_outputs(
    boundary: _Boundary, condition_row_addresses: set[str], demanded: set[str]
) -> list[BuildConcept]:
    """The handles the condition node still exposes: a column only the
    condition reads is dropped once applied."""
    return [
        h
        for h in boundary.handles
        if h.address not in condition_row_addresses
        or h.address in demanded
        or h.address in boundary.hidden
        or h.pseudonyms
    ]


def _fill_boundary(
    plan: NestedPlan,
    outputs: list[BuildConcept],
    rowset_outputs: list[BuildConcept],
    derived: list[str],
    wanted: set[str],
    environment: BuildEnvironment,
) -> _Boundary:
    produced = _produced(plan.node, outputs)
    boundary = _Boundary()
    _add_handles(
        boundary,
        [*rowset_outputs, *_rowset_handles(environment, derived)],
        derived,
        produced,
        wanted,
    )
    _add_align_arms(boundary, plan.built, produced)
    _add_multiselect_contents(boundary, outputs, produced)
    _add_presence_probes(boundary, outputs, derived, produced, environment)
    subset_sources = environment.domain_graph.subset_sources()
    _add_relation_members(boundary, derived, produced, subset_sources, environment)
    return boundary


def _rowset_node(
    plan: NestedPlan,
    boundary: _Boundary,
    derived: list[str],
    owned_handles: frozenset[str],
    environment: BuildEnvironment,
    depth: int,
) -> StrategyNode:
    handles = boundary.handles
    hidden = boundary.hidden
    # Probes are per-key presence markers, not part of the boundary's row grain.
    read = [
        h
        for h in handles
        if h.address not in hidden and not is_presence_probe(h.address)
    ]
    dedup = _fans_subset_join(plan.built, derived, read, environment)
    return RowsetNode(
        output_concepts=handles,
        input_concepts=boundary.inputs,
        parents=[plan.node],
        environment=plan.environment,
        depth=depth,
        grain=_boundary_grain(plan.built, derived, read, dedup, environment),
        force_group=dedup,
        hidden_concepts=hidden,
        partial_concepts=_scoped_partial(
            handles,
            environment.domain_graph.subset_sources(),
            owned_handles,
            environment,
        ),
        nullable_concepts=_nullable_handles(plan.node, handles),
    )
