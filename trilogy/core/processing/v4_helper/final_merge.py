"""FINAL over several contributors: its sides shaped, bridged and gated,
re-sourced ROOTs, the merge itself and its output projection."""

from collections import Counter, defaultdict
from collections.abc import (
    Callable,
    Iterable,
    Mapping,
    Sequence,
)
from dataclasses import dataclass

from trilogy.constants import logger
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    Derivation,
    Granularity,
    Purpose,
)
from trilogy.core.exceptions import UnresolvableQueryException
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build import (
    BoolExpr,
    BuildConcept,
    BuildGrain,
    BuildWhereClause,
    handle_content,
    rowset_of,
)
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.aggregate_rollup import (
    finer_than_grain,
    pending_rollups,
)
from trilogy.core.processing.condition_utility import (
    condition_implies,
    where_of,
)
from trilogy.core.processing.discovery_utility import (
    body_minted,
    raise_if_disconnected_for,
)
from trilogy.core.processing.functional_dependency import (
    build_fd_determines_all,
    strict_fd_closure,
)
from trilogy.core.processing.join_resolution import (
    PlannedPairs,
)
from trilogy.core.processing.nodes import (
    GroupNode,
    MergeNode,
    SelectNode,
    StrategyNode,
)
from trilogy.core.processing.nodes.base_node import region_reads
from trilogy.utility import unique

from .constants import GROUPING_DERIVATIONS
from .final_cover import output_covers
from .final_parts import (
    _carry_asked_keys,
    _clear_groupmate_completed_partials,
    _condition_join_plan,
    _dedup_to_mandatory,
    _filter_arg_parents,
    _FinalAssembly,
    _FinalExtras,
    _group_to_grain_if_required,
)
from .grain_contract import (
    _forced_dedup,
    _renders_grouped,
    _resolved_grain,
    _satisfy_parent_projection_contract,
    _wrap_for_grain,
)
from .group_parts import RootRequest
from .history import V4History
from .join_plan import (
    JoinPlan,
    PairingKind,
)
from .models import GroupAttrs
from .parent_folds import (
    _derives_from,
    _fold_constant_parents,
    _fold_passthrough_parents,
)
from .planned_keys import (
    _carry_planned_keys,
    _held_columns,
    _join_elected_bridges,
    _origin_group,
    _origin_singleton,
    _planned_join,
    _planned_side,
    _region_reads_by_side,
    _row_source_parents,
    _side_columns,
    side_groups,
    side_members,
)
from .projection import concept_satisfiable
from .source_planning import SourceRequest, plan_source
from .strategy_common import (
    _atoms_at,
    _concept_at,
    _concepts_at,
    _final_gate_keys,
    _gate_grain_keys,
    _grain_components,
    _iter_strategy_nodes,
    _leaf_datasources,
    _output_addresses,
    _own_members,
    under_span_scope,
)


def _root_atoms_satisfiable_from(
    atoms: list[BoolExpr],
    concepts: list[BuildConcept],
) -> list[BoolExpr]:
    available = {concept.address for concept in concepts}
    return [
        atom
        for atom in atoms
        if all(concept_satisfiable(arg, available) for arg in atom.row_arguments)
    ]


def _groups_null_grouping_keys(
    attrs: dict[str, GroupAttrs], gids: Iterable[str], environment: BuildEnvironment
) -> bool:
    """`node_nulls_grouping_keys` of these groups' nodes, read off what each
    outputs at stage 2."""
    return any(
        environment.pass_of(concept) is not None
        for gid in gids
        for address in attrs[gid].output_concepts
        if (concept := _concept_at(environment, address)) is not None
    )


def _mangled_rowset_content_addresses(environment: BuildEnvironment) -> set[str]:
    """Addresses of the hidden per-rowset alias concepts a rowset body's renamed
    outputs materialize (`select aid as k` stores `local._rs_k`; see
    ``SemanticState.mangle_rowset_alias``). These are internals of the rowset;
    an un-renamed output's content is the base concept itself and is excluded.
    Their auto-pseudonym back to the authored source is rename plumbing, not a
    join axis."""
    out: set[str] = set()
    for concept in [
        *environment.concepts.values(),
        *environment.alias_origin_lookup.values(),
    ]:
        content = handle_content(concept)
        name = rowset_of(concept)
        if content is not None and name is not None and body_minted(content, name):
            out.add(content.address)
    return out


def _rows_once(
    node: StrategyNode,
    plan: JoinPlan,
    origin: dict[int, str],
    environment: BuildEnvironment,
) -> StrategyNode:
    """A value over groups alone (`JoinPlan.over_groups`) is one row per tuple
    of what it outputs. Built over a bridge finer than its grain (a value at
    `city, tree_form` bridged by the rows by `city, species`) its rows repeat,
    and FINAL would pair each repeat: it is deduped to its outputs."""
    gid = _origin_group(node, origin)
    if gid is None or gid not in plan.over_groups:
        return node
    outputs = {o.address for o in node.output_concepts}
    if set(node.resolve().grain.components) <= outputs:
        return node
    node.unhide_output_concepts(list(node.output_concepts))
    deduped = _forced_dedup(node, list(node.output_concepts), environment)
    origin[id(deduped)] = gid
    return deduped


def _descends_from_any(node: StrategyNode, targets: set[int]) -> bool:
    return any(id(n) in targets for n in _iter_strategy_nodes(node))


def _subtree_restrictions(node: StrategyNode) -> tuple[list[BoolExpr], bool]:
    """Row-reducing filters applied anywhere under `node`: the conditions, and
    whether it also restricts in a way nothing can be compared against (a
    semijoin subselect or a row limit)."""
    conditions: list[BoolExpr] = []
    opaque = False
    for current in _iter_strategy_nodes(node):
        if current.conditions is not None:
            conditions.append(current.conditions)
        if current.existence_concepts or current.limit is not None:
            opaque = True
    return conditions, opaque


def _restrictions_survive(node: StrategyNode, siblings: list[StrategyNode]) -> bool:
    """Every row restriction `node` applies, a sibling applies too, so
    dropping it from the merge removes no rows."""
    conditions, opaque = _subtree_restrictions(node)
    if opaque:
        return False
    if not conditions:
        return True
    # a filter under a set feeder restricts the set, not the sibling's rows
    # (`Filters.set_gate_restricts_no_row`)
    sibling_conditions = [
        current.conditions
        for sibling in siblings
        for current in _iter_strategy_nodes(sibling, _row_source_parents)
        if current.conditions is not None
    ]
    return all(
        any(condition_implies(other, condition) for other in sibling_conditions)
        for condition in conditions
    )


def _merge_component_count(visible: list[set[str]], live: list[int]) -> int:
    """How many join-connected groups the live contributors form; a shared
    output address is the axis the merge would join them on."""
    component = {idx: idx for idx in live}
    for position, left in enumerate(live):
        for right in live[position + 1 :]:
            if not visible[left] & visible[right]:
                continue
            merged = {component[left], component[right]}
            target = min(merged)
            component = {
                idx: target if group in merged else group
                for idx, group in component.items()
            }
    return len(set(component.values()))


@dataclass(frozen=True)
class _FoldSides:
    """The merge contributors `_fold_covered_contributors` weighs: what each
    holds (`visible`), holds partial, and the regions it reads."""

    parents: list[StrategyNode]
    visible: list[set[str]]
    partials: list[set[str]]
    reads: list[frozenset[str]]
    needed: set[str]
    cover_nodes: set[int]
    relation_members: frozenset[str]

    def renders_in_full(self, idx: int, others: list[int]) -> bool:
        """Whether the survivors render every needed address `idx` carries,
        none of them PARTIAL where `idx` holds it complete."""
        visible, partials = self.visible, self.partials
        return all(
            any(
                address in visible[j]
                and (address in partials[idx] or address not in partials[j])
                for j in others
            )
            for address in visible[idx] & self.needed
        )


def _fold_stand_in(sides: _FoldSides, idx: int, dropped: set[int]) -> int | None:
    """The survivor contributor `idx` folds into, or None when it stays."""
    visible, reads, parent = sides.visible, sides.reads, sides.parents[idx]
    if visible[idx] & sides.relation_members:
        return None
    if not _descends_from_any(parent, sides.cover_nodes):
        return None
    live = [j for j in range(len(sides.parents)) if j not in dropped]
    others = [j for j in live if j != idx]
    # its rows are a region's: only a survivor holding them can stand in
    if reads[idx] and not any(reads[idx] <= reads[j] for j in others):
        return None
    # Nothing at all in `needed` means this is an axis contributor whose
    # value is the join itself, not a column; only a cover contributor
    # whose columns moved elsewhere is foldable here.
    if not others or not visible[idx] & sides.needed:
        return None
    # Its columns living elsewhere doesn't make it inert: it may be the
    # only contributor sharing an axis with two siblings that share none
    # with each other, and dropping the bridge cross-joins them ON 1=1.
    if _merge_component_count(visible, others) > _merge_component_count(visible, live):
        return None
    if not sides.renders_in_full(idx, others):
        return None
    # Exactly its own key is shared with the survivors: fewer and the join
    # fans out, more and the join CONSTRAINS: the contributor is pairing
    # columns (item->order) that the survivors would otherwise pair freely,
    # so dropping it is not a no-op even though every column still renders.
    shared = visible[idx] & set().union(*(visible[j] for j in others))
    if _resolved_grain(parent) != shared:
        return None
    # ...on one survivor: split over two, its join is what pairs them
    # (`city` off one, `species` off another, met on a filtered value)
    stand_in = next((j for j in others if shared <= visible[j]), None)
    if stand_in is None:
        return None
    # a survivor sharing none of its columns pairs with it on nothing
    # (a one-row total): its filter restricts no key of these rows
    paired = [sides.parents[j] for j in others if visible[j] & visible[idx]]
    if not _restrictions_survive(parent, paired):
        return None
    return stand_in


def _fold_covered_contributors(
    parents: list[StrategyNode],
    environment: BuildEnvironment,
    needed: set[str],
    cover_nodes: set[int],
    columns: list[set[str]],
    reads: list[frozenset[str]],
    absorbed: dict[int, list[StrategyNode]] | None = None,
) -> list[StrategyNode]:
    """Drop a merge contributor a sibling can now render in full. `absorbed`
    takes each dropped contributor by the survivor standing in for it: that
    survivor holds its group and pairs as it did, so the plan widens it to
    the dropped side's keys (`Filters.fold_keeps_its_pairing`).

    Election reads `output_concepts`, a projection boundary; the plan then
    widens a sibling PAST that boundary to the keys it owes, down to the scan
    that binds them. A contributor elected as the only exposer of a key can
    therefore end up rendering no column at all: the merge joins it to read
    nothing. The join is never built rather than built and deleted.

    `columns` are what each side holds, as stated (`_side_columns`): what its
    groups reach the merge with, what was folded into it or what a projection
    kept, and what the plan owes it. `reads` are the regions each side reads,
    off its group (`_planned_region_reads`). No built side's outputs or
    regions are read; its resolved grain, partial bindings and restrictions
    are.

    Rendering nothing is only the first condition; the rest are what make the
    drop row-identical rather than merely tidy:

    - The contributor was elected to cover a mandatory concept. An axis-only
      contributor (`_add_partial_completion_contributors`) is deliberately
      column-invisible (the axis IS its contribution), and is never folded.
      Nor is one holding a region's rows no survivor holds (`reads`), which
      covers an extent owner.
    - Dropping it leaves the survivors no less connected: it may be the only
      parent bridging two siblings that share no axis with each other.
    - A surviving sibling renders every needed address it carries, no less
      completely: a sibling holding the address PARTIAL cannot stand in for a
      complete binding.
    - What it shares with the survivors is exactly its own grain, so the join
      neither fanned them out nor constrained them.
    - It restricts no rows the survivors don't already restrict.
    """
    if len(parents) <= 1:
        return parents
    sides = _FoldSides(
        parents,
        columns,
        [{c.address for c in p.partial_concepts} for p in parents],
        reads,
        needed,
        cover_nodes,
        environment.all_scoped_join_group_members(),
    )
    dropped: set[int] = set()
    for idx, parent in enumerate(parents):
        stand_in = _fold_stand_in(sides, idx, dropped)
        if stand_in is None:
            continue
        logger.info(
            f"[v4] folding invisible FINAL contributor {type(parent).__name__} "
            f"outputs={sorted(columns[idx])}; siblings render all of "
            f"{sorted(columns[idx] & needed)}"
        )
        dropped.add(idx)
        if absorbed is not None:
            absorbed.setdefault(id(parents[stand_in]), []).append(parent)
    return [p for idx, p in enumerate(parents) if idx not in dropped]


def _padding_path(stream: StrategyNode) -> list[StrategyNode]:
    """`stream`, then each single-parent projection or grouping under it, down
    to the merge where its region padding happens; empty when there is none."""
    path = [stream]
    while not isinstance(path[-1], MergeNode):
        node = path[-1]
        if not isinstance(node, (SelectNode, GroupNode)) or len(node.parents) != 1:
            return []
        path.append(node.parents[0])
    return path


def _row_preserving(path: list[StrategyNode]) -> bool:
    """The merge's rows are `stream`'s: it is the merge, or projects it."""
    return len(path) == 1 or (
        len(path) == 2 and isinstance(path[0], SelectNode) and not path[0].conditions
    )


def _carries_through(
    path: list[StrategyNode],
    carried: list[BuildConcept],
    environment: BuildEnvironment,
) -> bool:
    """`carried` can pass up `path` without changing its rows. A grouping
    carries only what its keys determine, and only when it is keyed on each
    region's own span: a group uniting a region's padding with value NULLs
    (`count(customer_id) by bucket`, cat in the NULL bucket) would split on
    a column that is NULL on one and not the other."""
    for node in path:
        if not isinstance(node, GroupNode):
            continue
        keys = {
            c.address
            for c in node.output_concepts
            if c.derivation != Derivation.AGGREGATE
        }
        if not region_reads(node) <= keys or not build_fd_determines_all(
            environment, keys, [c.address for c in carried]
        ):
            return False
    return True


def _pads_a_value_null_group(
    spans: frozenset[str],
    contributor: StrategyNode,
    keys: set[str],
    keyspace: Keyspace,
) -> bool:
    """A stream reading the regions of `spans` NULLs one of `keys` on a
    region's rows, and `contributor` has a value-NULL group on it."""
    regions = keyspace.live_regions_within(spans)
    value_nulls = {c.address for c in contributor.nullable_concepts}
    return any(
        key in value_nulls
        and any(not keyspace.defined_on(key, region) for region in regions)
        for key in keys
    )


def _pair_inside_padding_streams(
    parents: list[StrategyNode],
    environment: BuildEnvironment,
    origin: dict[int, str],
    plan: JoinPlan,
    columns: Callable[[StrategyNode], set[str]],
    reads: list[frozenset[str]],
) -> list[StrategyNode]:
    """A grouping contributor holding no region pairs with a stream that
    padded one inside its own merge, there and not at FINAL.

    The stream's NULL on a `?` key it padded is mixed: padding on a region's
    row (cat, no order, so no bucket), a value elsewhere (order 100's NULL
    bucket). FINAL can only keep them apart with a column NULL exactly on the
    padded rows, and the stream need not carry one. Inside the merge the
    padded side's own keys are columns, so the earlier-padding guard
    (`join_padding._padding_guards`) applies.

    `columns` are what each side holds, as stated (`_side_columns`); a
    stream also holds what it took in. `reads` are the regions each side
    reads, off its group (`_planned_region_reads`)."""
    keyspace = environment.span_scope.keyspace
    out = list(parents)
    held = {id(p): columns(p) for p in parents}
    spans = {id(p): read for p, read in zip(parents, reads)}
    for stream in parents:
        path = _padding_path(stream)
        if not path or not spans[id(stream)]:
            continue
        merge = path[-1]
        for other in list(out):
            if (
                other is stream
                or any(n is stream for n in _iter_strategy_nodes(other))
                or any(n is other for n in _iter_strategy_nodes(stream))
            ):
                continue
            shared = held[id(other)] & held[id(stream)]
            if not shared or not _pads_a_value_null_group(
                spans[id(stream)], other, shared, keyspace
            ):
                continue
            carried = [
                o
                for o in other.output_concepts
                if o.address in held[id(other)] - held[id(stream)]
            ]
            # the merge reads `other`'s outputs already; the nodes above it
            # dropped them
            in_merge = (
                bool(carried)
                and {c.address for c in carried} <= merge.output_lcl.addresses
            )
            if (
                not in_merge
                and not (
                    isinstance(other, GroupNode)
                    and not spans[id(other)]
                    and _row_preserving(path)
                )
            ) or not _carries_through(path, carried, environment):
                continue
            logger.info(
                f"[v4] {sorted(c.address for c in carried)} pair inside the merge "
                f"that pads {sorted(shared)}, not at FINAL"
            )
            if not in_merge:
                merge.add_parents([other])
                _plan_moved_contributor(merge, other, stream, origin, plan)
                merge.input_concepts = unique(merge.input_concepts + carried, "address")
                merge.add_output_concepts(carried, rebuild=False)
            for node in reversed(path[:-1]):
                node.input_concepts = unique(node.input_concepts + carried, "address")
                node.add_output_concepts(carried, rebuild=False)
            for node in reversed(path):
                node.rebuild_cache()
            held[id(stream)] |= {c.address for c in carried}
            out.remove(other)
    return out


def _plan_moved_contributor(
    merge: StrategyNode,
    other: StrategyNode,
    stream: StrategyNode,
    origin: dict[int, str],
    plan: JoinPlan,
) -> None:
    """A FINAL contributor moved into `stream`'s merge pairs with the rows
    there as the FINAL plan pairs it with `stream`."""
    mine = side_members(other, origin)
    theirs = side_members(stream, origin)
    if (
        not isinstance(merge, MergeNode)
        or merge.planned_pairs is None
        or mine is None
        or theirs is None
    ):
        return
    keys = PlannedPairs({}, plan.pair_keys()).between(mine, theirs)
    merge.planned_pairs = merge.planned_pairs.joined(id(other), mine, keys)


def _raise_if_rowset_islanded(
    parents: list[StrategyNode],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
) -> None:
    """A FINAL contributor sharing no join axis with any sibling (no common
    output address, pseudonym link, or scoped-relation mate) is about to
    cross-join ON 1=1. With a rowset boundary involved that is the
    Disconnected case (a rowset is opaque; only a declared join relates it back
    to its base), not a legitimate scalar cross join: confirm against the
    shared connectivity check with rowset islanding ON and surface the typed
    subgraph error. Grainless parents (constants, global aggregates) cross-join
    legitimately and stay out of the component analysis."""
    row_bearing = [p for p in parents if p.grain and p.grain.components]
    if len(row_bearing) < 2:
        return
    if not any(
        rowset_of(o) is not None for p in row_bearing for o in p.output_concepts
    ):
        return
    mangled_contents = _mangled_rowset_content_addresses(environment)
    keys: list[set[str]] = []
    for parent in row_bearing:
        addrs: set[str] = set()
        for o in parent.output_concepts:
            addrs.add(o.address)
            # A mangled body-local's pseudonym back to its authored source
            # (`_rs_k` ~ `a.aid`) is rename plumbing, not a join axis; it is
            # the phantom bridge islanding exists to sever.
            if o.address not in mangled_contents:
                addrs.update(o.pseudonyms)
        for relation in environment.scoped_join_relations():
            if addrs & relation:
                addrs |= relation
        keys.append(addrs)
    component = list(range(len(row_bearing)))
    for i in range(len(keys)):
        for j in range(i + 1, len(keys)):
            if keys[i] & keys[j]:
                merged = {component[i], component[j]}
                target = min(merged)
                component = [target if c in merged else c for c in component]
    if len(set(component)) > 1:
        raise_if_disconnected_for(mandatory_list, None, environment, graph)

        # The connectivity check can pass while the components still share no
        # axis: authored relations can route the components through a THIRD
        # rowset no contributor materializes (`subset join weeks.ws =
        # cur.src_ws` + `subset join nxt.nxt_ws = weeks.nxt`, a bridge). The
        # declarations relate the models, but realizing them as a join axis
        # needs the bridge rowset's (ws, nxt) pairs as a merge contributor,
        # which synthesis does not build; the merge would silently cross-join
        # ON 1=1. Detect the bridge and raise the typed error instead.
        exposed_rowsets = {
            name
            for p in row_bearing
            for o in p.output_concepts
            if (name := environment.rowset_of(o.address)) is not None
        }
        rowsets_by_component: dict[int, set[str]] = defaultdict(set)
        for idx, comp in enumerate(component):
            for addr in keys[idx]:
                name = environment.rowset_of(addr)
                if name is not None and name not in exposed_rowsets:
                    rowsets_by_component[comp].add(name)
        bridge_counts: Counter[str] = Counter()
        for names in rowsets_by_component.values():
            bridge_counts.update(names)
        bridges = sorted(n for n, count in bridge_counts.items() if count > 1)
        if bridges:
            raise UnresolvableQueryException(
                f"Query outputs are related only through rowset(s) "
                f"{bridges} joined on both sides (a bridge), which no "
                "output-producing source materializes; planning this join is "
                "not supported. Select a column from the bridge rowset, or "
                "join the outputs' sources directly."
            )


def _final_supply(
    side: StrategyNode,
    origin: dict[int, str],
    plan: JoinPlan,
    rendered: Mapping[str, frozenset[str]],
    narrowed: Mapping[int, frozenset[str]],
    environment: BuildEnvironment,
) -> set[str]:
    """What a FINAL side supplies its siblings' projection: what it holds as
    stated, widening included, less an authored relation member it does not
    hold before it. That member pairs through the relation, never as a
    column (a rowset's `wc` meets `customer_id` on `union join`)."""
    held = _held_columns(side, origin, rendered, narrowed, {})
    authored = environment.all_scoped_join_group_members() - held
    return _side_columns(side, origin, plan, rendered, narrowed, {}) - authored


def _folded_constants(
    folded: Mapping[int, set[str]],
    replaced: Iterable[tuple[StrategyNode, StrategyNode]],
    absorbed: Mapping[int, list[StrategyNode]],
) -> dict[int, set[str]]:
    """The constants `_fold_constant_parents` widened onto each side, keyed
    by the side as it now stands: projected in its place, or absorbing it."""
    out = {id(new): set(folded.get(id(old), set())) for new, old in replaced}
    for key, nodes in absorbed.items():
        for node in nodes:
            out.setdefault(key, set()).update(out.get(id(node), set()))
    return {key: cols for key, cols in out.items() if cols}


def _final_parent_shaped(
    parent: StrategyNode,
    origin: dict[int, str],
    attrs: dict[str, GroupAttrs],
    projected: set[int],
) -> bool:
    """A FINAL contributor's rows are shaped when its group's stage-2 rows
    are, when it renders grouped, or when the FINAL projected it itself."""
    gid = _origin_group(parent, origin)
    return (
        (gid is not None and attrs[gid].shapes_rows)
        or id(parent) in projected
        or _renders_grouped(parent)
    )


def _projection_root_concepts(
    concepts: list[BuildConcept],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    addresses: set[str] = set()
    for concept in concepts:
        addresses.add(concept.address)
        grain_components = _grain_components(concept)
        addresses.update(grain_components)
        # A property's keys identify the row it belongs to (address.city ->
        # address.id), so the dim scan needs them. But a self-grained identifier
        # (grain == {itself}) may carry keys that are a COARSER parent grain
        # (a fact's customer id keyed by the fact's line grain); expanding
        # those drags the fact into an otherwise pure dimension scan. Skip keys
        # for such identifiers.
        if grain_components != {concept.address}:
            addresses.update(concept.keys or set())
    # an aggregate is read at its own grain: a key finer than it (`site` under
    # a sum by `zone`) would read a summary's rows un-rolled
    rolled = [c for c in concepts if c.is_aggregate]
    named = {c.address for c in concepts}
    return [
        c
        for address in sorted(addresses)
        if (c := _concept_at(environment, address)) is not None
        and (
            address in named
            or not any(
                finer_than_grain(c, r.grain, environment.concepts) for r in rolled
            )
        )
    ]


def _fresh_final_root_projection(
    projected: list[BuildConcept],
    environment: BuildEnvironment,
    graph: ReferenceGraph,
    history: V4History,
    conditions: BuildWhereClause | None,
    arm_local: bool,
) -> StrategyNode | None:
    node = plan_source(
        SourceRequest(
            outputs=projected,
            environment=environment,
            graph=graph,
            history=history,
            conditions=conditions,
            arm_local=arm_local,
        )
    )
    if node is None or conditions is None:
        return node
    # plan_source validates a conditioned request as COMPLETE when the plan
    # merely CARRIES the condition's row args (see `_conditions_met`'s
    # found-addresses clause), on the assumption that a later step applies the
    # WHERE. This re-slice has no such after-step, so an unapplied condition
    # silently vanishes (a NULL-enrichment row rides the FINAL merge back in).
    # Wrap unless the plan provably applies it.
    for existing in (node.conditions, node.preexisting_conditions):
        if existing is not None and condition_implies(existing, conditions.conditional):
            return node
    return SelectNode(
        output_concepts=node.output_concepts,
        input_concepts=node.output_concepts,
        environment=environment,
        parents=[node],
        conditions=conditions.conditional,
    )


def _distinct_projection(
    node: StrategyNode, concepts: list[BuildConcept], environment: BuildEnvironment
) -> StrategyNode:
    """`node` deduplicated to `concepts`, whole; itself when already there."""
    usable = {o.address for o in node.usable_outputs}
    outputs = unique([c for c in concepts if c.address in usable], "address")
    grain = set(node.grain.components) if node.grain else set()
    if not outputs or (grain and grain <= {c.address for c in outputs}):
        return node
    return _forced_dedup(node, outputs, environment)


def _sole_partners(plan: JoinPlan, contributors: Sequence[str]) -> frozenset[str]:
    """The sides some contributor pairs with alone under `plan`: joined
    whatever the islands, since another side exposing the same column is no
    pairing the plan states (a species value beside two scans of the trees,
    planned on `species` with only one of them)."""
    sole: set[str] = set()
    for gid in contributors:
        partners = {
            p.right if p.left == gid else p.left
            for p in plan.pairings
            if gid in (p.left, p.right)
            and p.left != p.right
            and p.kind != PairingKind.SCALAR
        }
        if len(partners) == 1:
            sole |= partners
    return frozenset(sole)


def _join_gate_hosts(
    parents: list[StrategyNode],
    gate_keys: frozenset[str],
    extras: _FinalExtras,
    built: dict[str, StrategyNode],
) -> list[StrategyNode]:
    """`parents` plus the row stream the plan elected for each of `gate_keys`,
    which the plan has none of them carry (a key pinned to columns their rows
    lack)."""
    for address in sorted(gate_keys):
        host = extras.gate_hosts.get(address)
        if host and (node := _planned_side(built, host)) not in parents:
            parents = parents + [node]
    return parents


def _filter_only_root_concepts(
    gid: str,
    group_concepts: list[BuildConcept],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> list[BuildConcept]:
    """The bucket's filter-only WHERE args its projection lacks."""
    # A filter-only WHERE arg the SELECT never projects (a dim attribute
    # FD by this dim bucket's key) is not in `group_concepts`, so
    # `_root_atoms_satisfiable_from` would drop its atom and the fresh
    # re-source would lose the WHERE. When such an arg was peeled INTO
    # this bucket (a primary member), add it to the projection so
    # plan_source sources the dim table and applies the filter. It
    # isn't mandatory, so the FINAL merge selects only the outputs and
    # never leaks it. Restricted to bucket members so a
    # global-aggregate/cross-arm filter arg (handled as a hidden
    # cross-join input via `_filter_arg_parents`) is untouched.
    bucket_members = _own_members(attrs, gid)
    seen_group_addrs = {c.address for c in group_concepts}
    # A materialized aggregate's scan applies a WHERE finer than its grain
    # itself (`ConceptAttrs.scan_filtered`); projecting that filter column
    # would read the summary's rows at the filter's grain, un-rolled.
    rolled = [c for c in group_concepts if c.is_aggregate]
    return [
        c
        for address in sorted(
            arg.address
            for atom in _atoms_at(attrs, gid)
            for arg in atom.row_arguments
            if arg.address in bucket_members
        )
        if address not in seen_group_addrs
        and (c := _concept_at(environment, address)) is not None
        and not any(finer_than_grain(c, r.grain, environment.concepts) for r in rolled)
    ]


def _fresh_root_resource(
    gid: str,
    node: StrategyNode,
    group_concepts: list[BuildConcept],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    root_request: RootRequest,
    graph: ReferenceGraph,
    history: V4History,
    arms_delivered: bool,
) -> StrategyNode | None:
    """The root re-sourced over `group_concepts`, or None when `node`
    already answers it or an atom is one the scan cannot state."""
    root_atoms = _atoms_at(attrs, gid)
    satisfiable = _root_atoms_satisfiable_from(root_atoms, group_concepts)
    # The fresh re-source keeps the root group's own WHERE, and is
    # skipped when an atom is one the scan cannot state (its value
    # comes from a constraint parent): `node` alone applies it.
    # The root re-sources under the scope it was built under.
    with under_span_scope(environment, root_request.scope):
        # a region domain's rows are identified by its spans: a
        # rename it carries (`group_id as g`) adds no grain of its own
        projected = (
            unique(group_concepts, "address")
            if attrs[gid].extent_spans
            else _projection_root_concepts(group_concepts, environment)
        )
        request = RootRequest(
            frozenset(c.address for c in projected),
            where_of(satisfiable),
            environment.span_scope,
            preexisting=root_request.preexisting,
        )
        # Only a request the built node does not answer is planned:
        # the preserved keys and filter-only args widened it beyond
        # what the scan carries, or the scope moved.
        return (
            _fresh_final_root_projection(
                projected,
                environment,
                graph,
                history,
                request.conditions,
                arms_delivered,
            )
            if projected
            and len(satisfiable) == len(root_atoms)
            and not request.answered_by(node, root_request)
            else None
        )


def _wrap_root_for_merge(
    gid: str,
    node: StrategyNode,
    merge_concepts: list[BuildConcept],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    projection_grain: frozenset[str],
    grouping_sibling: bool,
) -> list[StrategyNode]:
    if not attrs[gid].extent_spans:
        return _wrap_for_grain(
            node,
            merge_concepts,
            environment,
            projection_grain,
            dedup_orthogonal=grouping_sibling,
        )
    # A region's rows are identified by ALL its spans together:
    # bucketing the keys by natural grain would stitch each back
    # on its own and NULL the rest on the extension rows.
    wrapped = _distinct_projection(node, merge_concepts, environment)
    wrapped.region_spans = attrs[gid].extent_spans
    return [wrapped]


def _resourced_root_contributor(
    gid: str,
    node: StrategyNode,
    group_concepts: list[BuildConcept],
    projection_grain: frozenset[str],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    root_request: RootRequest,
    graph: ReferenceGraph,
    history: V4History,
    arms_delivered: bool,
    grouping_sibling: bool,
) -> tuple[StrategyNode, list[StrategyNode]]:
    """A ROOT contributor to FINAL, re-sourced when the merge needs more of
    it than its build carries (preserved join keys, filter-only args), and
    wrapped to the grain the merge joins it at: the source and its wraps."""
    filter_only_concepts = _filter_only_root_concepts(
        gid, group_concepts, attrs, environment
    )
    group_concepts.extend(filter_only_concepts)
    fresh = _fresh_root_resource(
        gid,
        node,
        group_concepts,
        attrs,
        environment,
        root_request,
        graph,
        history,
        arms_delivered,
    )
    if fresh is not None:
        node = fresh
    # The filter-only args above exist so the scan can SOURCE and APPLY
    # the WHERE; they are not columns the merge consumes. Bucketing them
    # by natural grain shatters off a GroupNode at the filter's own grain
    # (`date_dim.date` -> {date_sk}) that projects nothing anyone reads,
    # and it shares no key with the real projection, so the merge
    # cross-joins it ON 1=1. The condition is already applied inside
    # `node`, so dropping them here loses nothing.
    merge_concepts = [c for c in group_concepts if c not in filter_only_concepts]
    wrapped = _wrap_root_for_merge(
        gid,
        node,
        merge_concepts,
        attrs,
        environment,
        projection_grain,
        grouping_sibling,
    )
    return node, wrapped


def _resourced_root_bridge(
    gid: str,
    node: StrategyNode,
    keys: frozenset[str],
    filter_only: set[str],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
    root_request: RootRequest | None,
    graph: ReferenceGraph,
    history: V4History,
    arms_delivered: bool,
) -> StrategyNode:
    """A ROOT bridge supplies only the keys it pairs on. Where one unfiltered
    scan of its own binds them (`species, tree_form` off the species lookup,
    not the trees joined to it), it is re-sourced and deduplicated to them as
    a ROOT contributor is, so the FINAL joins the lookup instead of
    regrouping the row stream. A re-source reading more (a join, a WHERE)
    builds a second copy of rows the bridge's own node already shares. A
    bridge holding an argument of the FINAL's WHERE stays whole: the WHERE
    reads it there."""
    if (
        root_request is None
        or attrs[gid].derivation != Derivation.ROOT
        or attrs[gid].extent_spans
        or filter_only & {o.address for o in node.output_concepts}
    ):
        return node
    source, wraps = _resourced_root_contributor(
        gid,
        node,
        _concepts_at(environment, keys),
        keys,
        attrs,
        environment,
        root_request,
        graph,
        history,
        arms_delivered,
        False,
    )
    leaves = set(_leaf_datasources(source))
    lookup = (
        len(leaves) == 1
        and leaves < set(_leaf_datasources(node))
        and source.conditions is None
    )
    return wraps[0] if lookup and len(wraps) == 1 else node


def _undetermined_output_keys(
    outputs: Sequence[BuildConcept],
    grain: frozenset[str],
    environment: BuildEnvironment,
) -> frozenset[str]:
    """Output keys the suppliers' pins do not determine: a row stream supplies
    them beside a grouped value, and the merge's rows are unique only with
    them (`select city, species, city ? sum(h) by city > 2`)."""
    return frozenset(
        c.address
        for c in outputs
        if c.purpose == Purpose.KEY
        and c.derivation == Derivation.ROOT
        and not build_fd_determines_all(environment, grain, {c.address})
    )


def _merged_final(
    fa: "_FinalAssembly", mandatory_list: list[BuildConcept], graph: ReferenceGraph
) -> StrategyNode | None:
    """FINAL over several contributors: its sides shaped, bridged and gated,
    under one merge."""
    parents = _resourced_final_roots(fa)
    parents = _shaped_final_sides(fa, parents)
    parents = _joined_final_bridges(fa, parents)
    _raise_if_rowset_islanded(parents, mandatory_list, fa.environment, graph)
    shown = _final_outputs(fa, parents)
    parents = _joined_final_gates(fa, parents, shown)
    return _final_merge(fa, parents, shown)


def _resourced_final_roots(fa: _FinalAssembly) -> list[StrategyNode]:
    """The contributors as FINAL joins them, each at its declared identity.
    Only root scans are re-sourced and wrapped: their grain is the row-level
    source-table grain (often much wider than the merge wants), and a SELECT
    DISTINCT-style projection is always safe. Wrapping an intermediate
    aggregate is not: it would re-aggregate partial sums."""
    environment, plan, attrs = fa.environment, fa.plan, fa.attrs
    contributing = list(fa.per_group.keys())
    # A grouping-sets sibling suppresses the FINAL dedup (`_group_to_grain_if_
    # required` passes a subtotal-bearing merge through), so a row-grain leaf
    # contributor must dedup itself before the merge instead.
    grouping_sibling = _groups_null_grouping_keys(attrs, contributing, environment)
    parents: list[StrategyNode] = []
    for gid in contributing:
        node = fa.built[gid]
        if attrs[gid].derivation != Derivation.ROOT:
            parents.append(node)
            continue
        # a carried key, and the keys it pairs on, must survive the wrap:
        # grouping to a grain without one dedups it straight back out. An
        # authored relation's member pairs as authored, never as a column.
        carry = plan.carry_demands[gid] | (
            plan.keys_for(gid) - environment.all_scoped_join_group_members()
        )
        group_concepts = list(fa.per_group[gid])
        seen_group_concepts = {concept.address for concept in group_concepts}
        group_concepts.extend(
            c
            for address in sorted(carry | set(fa.extras.carried_by(gid)))
            if (c := _concept_at(environment, address)) is not None
            and address not in seen_group_concepts
        )
        source, wraps = _resourced_root_contributor(
            gid,
            node,
            group_concepts,
            fa.final_merge_grain | carry,
            attrs,
            environment,
            fa.root_requests[gid],
            fa.graph,
            fa.history,
            fa.arms_delivered,
            grouping_sibling,
        )
        fa.origin.update((id(wrap), gid) for wrap in wraps)
        fa.projected.update(id(wrap) for wrap in wraps if wrap is not source)
        fa.wrapped.update(
            (id(wrap), frozenset(o.address for o in wrap.usable_outputs))
            for wrap in wraps
            if wrap is not source
        )
        parents.extend(wraps)
    return [
        (
            _at_declared_identity(
                parent,
                parents,
                attrs[side],
                plan.identity[side] | plan.keys_for(side),
                environment,
                fa.cover.owed(side) | fa.filter_only_addrs,
            )
            if (side := fa.origin.get(id(parent))) is not None
            else parent
        )
        for parent in parents
    ]


def _shaped_final_sides(
    fa: _FinalAssembly, parents: list[StrategyNode]
) -> list[StrategyNode]:
    """The sides narrowed to what FINAL reads and widened to the keys its
    plan pairs them on, siblings one projection renders folded into it."""
    environment, plan, origin, built = fa.environment, fa.plan, fa.origin, fa.built
    # Sibling contributors that descend from a common richer parent (one
    # renames the aggregate's grouping key while others derive from that same
    # aggregate) expose no shared output key (their declared grain is the
    # source-row grain), so the merge would cross-join them ON 1=1. Fold any
    # contributor whose outputs a row-preserving sibling already renders off
    # its own parents, collapsing the columns into one projection instead of
    # joining (same passthrough logic the per-group `_pre_merge_parents`
    # uses).
    final_needed = fa.mandatory_addresses | set(fa.final_merge_grain)
    folded: dict[int, set[str]] = {}
    parents = _fold_constant_parents(parents, final_needed, folded)
    # the FINAL WHERE reads its filter-only args off these parents
    contracted = parents
    fa.reaches = {
        gid: (
            fa.cover.holds(gid) & strict_fd_closure(environment, fa.built_filters[gid])
            if gid in fa.built_filters
            else fa.cover.holds(gid)
        )
        for gid in built
    }
    parents = _satisfy_parent_projection_contract(
        parents,
        [_final_parent_shaped(p, origin, fa.attrs, fa.projected) for p in parents],
        final_needed | fa.filter_only_addrs,
        fa.final_merge_grain,
        environment,
        [
            _final_supply(p, origin, plan, fa.reaches, fa.wrapped, environment)
            for p in parents
        ],
    )
    fa.narrowed = fa.wrapped | {
        id(new): frozenset(o.address for o in new.usable_outputs)
        for new, old in zip(parents, contracted)
        if new is not old
    }
    replaced = list(zip(parents, contracted))
    parents = _fold_passthrough_parents(
        parents,
        _region_reads_by_side(fa.group_graph, fa.attrs, parents, origin),
        fa.absorbed,
    )
    fa.constants = _folded_constants(folded, replaced, fa.absorbed)
    fa.also_holds = {
        key: frozenset(side_groups(nodes, origin)) for key, nodes in fa.absorbed.items()
    }
    _carry_planned_keys(parents, origin, plan, environment, fa.holdings(parents))
    parents = fa.project_planned_keys(parents)
    parents = [_rows_once(p, plan, origin, environment) for p in parents]
    covered: dict[int, list[StrategyNode]] = {}
    parents = _fold_covered_contributors(
        parents,
        environment,
        final_needed | fa.filter_only_addrs | _final_gate_keys(fa.attrs, environment),
        {id(built[gid]) for gid, concepts in fa.per_group.items() if concepts},
        [fa.side_cols(p) for p in parents],
        fa.region_reads(parents),
        covered,
    )
    if covered:
        for key, nodes in covered.items():
            fa.also_holds[key] = fa.also_holds.get(key, frozenset()) | frozenset(
                side_groups(nodes, origin)
            )
        _carry_planned_keys(parents, origin, plan, environment, fa.holdings(parents))
    return parents


def _joined_final_bridges(
    fa: _FinalAssembly, parents: list[StrategyNode]
) -> list[StrategyNode]:
    """The elected bridges joined beside the sides; a bridge over grouped
    rows takes the keys widening could not as a lookup."""
    plan, built, bridges = fa.plan, fa.built, fa.bridges
    unbridged = len(parents)
    looked_up = [gid for gid in bridges if plan.carry_demands.get(gid)]
    bridge_sides = {
        gid: _resourced_root_bridge(
            gid,
            _planned_side(built, gid),
            plan.keys_for(gid) | plan.carry_demands.get(gid, frozenset()),
            fa.filter_only_addrs,
            fa.attrs,
            fa.environment,
            fa.root_requests.get(gid),
            fa.graph,
            fa.history,
            fa.arms_delivered,
        )
        for gid in bridges
    }
    for gid in bridges:
        if bridge_sides[gid] is not built[gid]:
            fa.origin[id(bridge_sides[gid])] = gid
            fa.narrowed[id(bridge_sides[gid])] = frozenset(
                o.address for o in bridge_sides[gid].usable_outputs
            )
    bridge_sides.update(
        (gid, node) for gid, node in built.items() if gid not in bridge_sides
    )
    parents = _join_elected_bridges(
        parents,
        [(bridge_sides[gid], plan.keys_for(gid)) for gid in bridges],
        fa.environment,
        frozenset(
            id(_planned_side(bridge_sides, gid))
            for gid in fa.bridged.keying
            | _sole_partners(plan, list(fa.per_group.keys()))
        ),
    )
    widened = {id(bridge_sides[gid]) for gid in looked_up}
    parents = (
        parents[:unbridged]
        + [p for p in parents[unbridged:] if id(p) not in widened]
        + fa.project_planned_keys([p for p in parents[unbridged:] if id(p) in widened])
    )
    return _pair_inside_padding_streams(
        parents,
        fa.environment,
        fa.origin,
        plan,
        fa.side_cols,
        fa.region_reads(parents),
    )


@dataclass
class _FinalOutputs:
    """What FINAL's merge emits beside the mandatory outputs its sides
    carry, and the WHERE arguments' producers it joins."""

    outputs: list[BuildConcept]
    # a mandatory concept a side computes only under a pseudonym alias: an
    # output of the merge, never an input
    pseudonym_only: set[str]
    supplied_filter_args: list[BuildConcept]
    axis_mates: list[BuildConcept]
    region_keys: list[BuildConcept]
    arg_nodes: list[StrategyNode]
    arg_concepts: list[BuildConcept]


def _final_outputs(fa: _FinalAssembly, parents: list[StrategyNode]) -> _FinalOutputs:
    environment, mandatory_list = fa.environment, fa.mandatory_list
    mandatory_addresses = fa.mandatory_addresses
    available = _output_addresses(parents)
    # A mandatory concept a parent computes only under a pseudonym alias (`merge
    # derived_measure into measure`: the parent outputs the derivation, the user
    # wrote the merge target) is covered but not address-available. It must ride
    # as an OUTPUT (resolve_concept_map's targets loop maps it to the parent via
    # the pseudonym) but never as an INPUT; an inherited input is skipped by
    # that loop and the column would dangle. The sole-contributor path solves
    # the same gap with _bridge_pseudonyms; this is the merge-path equivalent.
    pseudonym_only = {
        c.address
        for c in mandatory_list
        if c.address not in available
        and any(
            output_covers(o, c)
            for p in parents
            for o in p.output_concepts
            if o.address not in p.hidden_concepts
        )
    }
    outputs = [
        c
        for c in mandatory_list
        if c.address in available or c.address in pseudonym_only
    ]
    # Each filter-only arg no side holds (e.g. the global aggregate) joins
    # from the producer the plan elected, as a hidden cross-join input; a ROOT
    # side carried its own through its wrap.
    spans = frozenset().union(*fa.region_reads(parents))
    arg_nodes, arg_concepts = _filter_arg_parents(fa.built, fa.extras.arg_producers)
    # A filter-only arg a contributor ALREADY supplies (`rs.sa is not null`
    # beside a boundary outputting rs.sa) must ride the merge as a hidden
    # input; otherwise the merge's WHERE references a column it never
    # carried and join resolution re-joins the producer as a second,
    # PRE-filtered sibling (a preserving relation then re-admits the
    # filtered rows).
    supplied_filter_args = [
        o
        for p in parents
        for o in p.output_concepts
        if o.address in (fa.filter_only_addrs & available)
        and o.address not in p.hidden_concepts
    ]
    # A mandatory COALESCING key-group member whose mate rides an axis-only
    # completion contributor (see `_add_partial_completion_contributors`): the
    # merge must EMIT the mate (hidden below) or parent dedup drops the mate's
    # side as redundant and the projected member silently collapses back to
    # its own side's domain (bare-member projection).
    axis_mates: list[BuildConcept] = []
    if environment.scoped_join_key_groups:
        coalescing_addrs = environment.domain_graph.coalescing_relation_members()
        for relation in environment.scoped_join_relations():
            if not relation & mandatory_addresses & coalescing_addrs:
                continue
            axis_mates.extend(
                _concepts_at(
                    environment, sorted((relation - mandatory_addresses) & available)
                )
            )
    # A region's rows join back on its spans, from the domain or from whatever
    # read it. One the statement never names still has to be an output of this
    # merge: the host side is the one carrying the licensed keys the merge EMITS.
    region_keys = [
        c
        for span in sorted(spans)
        if span in available
        and span not in mandatory_addresses
        and (c := _concept_at(environment, span)) is not None
    ]
    return _FinalOutputs(
        outputs=unique(outputs + axis_mates + region_keys, "address"),
        pseudonym_only=pseudonym_only,
        supplied_filter_args=supplied_filter_args,
        axis_mates=axis_mates,
        region_keys=region_keys,
        arg_nodes=arg_nodes,
        arg_concepts=arg_concepts,
    )


def _joined_final_gates(
    fa: _FinalAssembly, parents: list[StrategyNode], shown: _FinalOutputs
) -> list[StrategyNode]:
    """A gate keyed by a column no contributor projects (`count(id) by
    genus`, genus derived from a scanned column) pairs on that key, as in
    `_apply_final_conditions`: carried hidden, or the merge joins on
    nothing."""
    stated = set().union(
        *(
            _side_columns(p, fa.origin, fa.plan, fa.reaches, fa.narrowed, fa.absorbed)
            for p in parents
        )
    )
    gate_keys = _gate_grain_keys(shown.arg_concepts) - stated
    if not shown.arg_nodes or not gate_keys:
        return parents
    asks = _condition_join_plan(
        fa.per_group,
        [*fa.bridges, *fa.extras.groups],
        gate_keys,
        fa.mandatory_list,
        fa.group_graph,
        fa.attrs,
        fa.environment,
    )
    _carry_asked_keys([*parents, *shown.arg_nodes], fa.origin, asks, fa.environment)
    # a demand counts once delivered: a side over grouped rows can hold none
    carried = frozenset().union(
        *(
            asks.carry_demands.get(gid, frozenset())
            & {o.address for o in parent.output_concepts}
            for parent in parents
            for gid in side_members(parent, fa.origin) or ()
        )
    )
    parents = _join_gate_hosts(parents, gate_keys - carried, fa.extras, fa.built)
    # the carried keys are pairing keys: a gate joined short of them pairs
    # every row sharing the rest (`SelectGrain.gate_paired_short_of_its_grain`)
    if carried:
        fa.plan = asks
    return parents


def _final_merge_sides(
    fa: _FinalAssembly, parents: list[StrategyNode], shown: _FinalOutputs
) -> tuple[list[StrategyNode], frozenset[int]]:
    """The FINAL merge's sides, the WHERE arguments' producers appended, and
    which of them are lookups onto the sides' rows."""
    mandatory_addresses = fa.mandatory_addresses
    parents = _dedup_beside_resummed_gates(
        parents,
        shown.arg_nodes,
        fa.filter_only_addrs | mandatory_addresses,
        mandatory_addresses,
        fa.environment,
    )
    # a WHERE argument's producer is a lookup onto the sides' rows
    lookups = frozenset(id(node) for node in shown.arg_nodes if node not in parents)
    parents = parents + shown.arg_nodes
    sides = side_groups(parents, fa.origin)
    if unplanned := set(sides) - set(fa.plan.contributors):
        raise ValueError(
            f"[v4] FINAL merge joins {sorted(unplanned)}, which its join plan "
            "never elected. This is a planner bug."
        )
    return parents, lookups


def _final_merge_hidden(shown: _FinalOutputs, mandatory: set[str]) -> set[str]:
    return {
        c.address
        for c in (
            *shown.arg_concepts,
            *shown.supplied_filter_args,
            *shown.axis_mates,
            *shown.region_keys,
        )
    } - mandatory


def _final_merge_grain_of(
    fa: _FinalAssembly, outputs: list[BuildConcept]
) -> BuildGrain | None:
    # A non-grouping dimension contributor only supplies FD attributes; if it
    # sits at a finer (row-level) grain it must not widen the merge grain, or it
    # fans the aggregate out (customer dims joined through a returns fact land
    # at returns grain). Pinning the grain lets the merge's
    # force_group collapse back to the aggregate grain. Left None when there is
    # no grouping contributor, so plain row merges keep their current behavior.
    final_merge_grain = fa.final_merge_grain
    if not final_merge_grain:
        return None
    return BuildGrain.from_concepts(
        final_merge_grain
        | _undetermined_output_keys(outputs, final_merge_grain, fa.environment),
        environment=fa.environment,
    )


def _final_merge_dedup(
    fa: _FinalAssembly, merged: StrategyNode, shown: _FinalOutputs
) -> StrategyNode | None:
    """The FINAL merge deduped to the requested output grain."""
    final_contract = fa.final_contract
    # A hidden axis mate rides sides kept at their own finer row grain, and the
    # merge's claimed grain predates that fan, so grain-satisfaction checks
    # wave the dedup through, same trap as the probe-feeder branch above.
    # Collapse explicitly to the coalesced axis. A hidden region join key is
    # the same story: the in-place narrowing would take it off the merge that
    # hosts by it.
    if (shown.axis_mates or shown.region_keys) and final_contract.deduplicate_to_grain:
        return _dedup_to_mandatory(merged, fa.mandatory_addresses, fa.environment)
    # Dedup the assembled merge to the requested output grain (as the
    # single-contributor path above does). A contributor left whole at a
    # finer row grain (a root scan kept at {store, wh, product} to preserve a
    # join key) otherwise leaks duplicate rows when its internal keys drop
    # out of the output grain. No-op when the merge already sits at the
    # mandatory grain (the common aggregate+dim case force_groups to
    # merge_grain == output grain).
    return _group_to_grain_if_required(
        merged,
        fa.mandatory_list,
        final_contract,
        fa.environment,
    )


def _final_merge(
    fa: _FinalAssembly, parents: list[StrategyNode], shown: _FinalOutputs
) -> StrategyNode | None:
    """The FINAL merge over the shaped sides and the WHERE arguments'
    producers, deduped to the requested output grain."""
    environment, outputs = fa.environment, shown.outputs
    parents, lookups = _final_merge_sides(fa, parents, shown)
    held = {
        id(parent): own | fa.also_holds.get(id(parent), frozenset())
        for parent in parents
        if (own := _origin_singleton(parent, fa.origin)) is not None
    }
    merge_plan = fa.plan.across(list(held.values()))
    logger.info(f"[v4] FINAL join plan: {merge_plan}")
    merge_inputs = unique(
        [c for c in outputs if c.address not in shown.pseudonym_only]
        + shown.arg_concepts
        + shown.supplied_filter_args,
        "address",
    )
    hidden = _final_merge_hidden(shown, fa.mandatory_addresses)
    merge_grain = _final_merge_grain_of(fa, outputs)
    # The request atoms already applied inside contributing groups: the final
    # merge must know them so its join typing never null-extends the branch
    # that carries one; a row-preserving join there resurrects rows the
    # request WHERE rejected.
    applied_atoms = where_of(
        [atom for group in fa.attrs.values() for atom in group.condition_atoms]
    )
    final_conditions = fa.final_conditions
    merged = MergeNode(
        input_concepts=merge_inputs,
        output_concepts=outputs,
        environment=environment,
        parents=parents,
        grain=merge_grain,
        conditions=final_conditions.conditional if final_conditions else None,
        preexisting_conditions=applied_atoms.conditional if applied_atoms else None,
        hidden_concepts=hidden or None,
        # A bare axis-member projection's output IS the joined relation row by
        # row (contract stage 2 set deduplicate_to_grain=False); the merge must
        # not collapse the authored fan-out back to distinct key pairs.
        whole_grain=not fa.final_contract.deduplicate_to_grain,
        host_stitch=True,
        lookups=lookups,
        **_planned_join(
            merge_plan, {id(parent): held.get(id(parent)) for parent in parents}
        ),
    )
    _clear_groupmate_completed_partials(merged, environment)
    return _final_merge_dedup(fa, merged, shown)


def _dedup_beside_resummed_gates(
    parents: list[StrategyNode],
    arg_nodes: list[StrategyNode],
    gates: set[str],
    mandatory_addresses: set[str],
    environment: BuildEnvironment,
) -> list[StrategyNode]:
    """A gate the FINAL re-sums off a summary's partials (`having sum(x) by
    city, form` off per-species sums) counts each partial once per merged
    row: a row stream finer than the partials' rows is taken once per row of
    theirs first (`Rollup.resum_beside_finer_rows_multiplies`)."""
    rows: set[str] = set()
    for node in (*parents, *arg_nodes):
        resolved = node.resolve()
        if any(
            c.address in gates
            for c in pending_rollups(resolved.rollup_concepts, resolved.grain)
        ):
            rows |= set(resolved.grain.components)
    if not rows:
        return parents
    closure = strict_fd_closure(environment, frozenset(rows))
    out: list[StrategyNode] = []
    for parent in parents:
        kept = [
            o
            for o in parent.usable_outputs
            if o.address in closure or o.granularity == Granularity.SINGLE_ROW
        ]
        held = {o.address for o in parent.usable_outputs}
        if (
            isinstance(parent, GroupNode)
            or parent.force_group
            or _resolved_grain(parent) <= closure
            or not kept
            or not held & mandatory_addresses <= {o.address for o in kept}
        ):
            out.append(parent)
            continue
        out.append(_forced_dedup(parent, kept, environment, closure))
    return out


def _at_declared_identity(
    node: StrategyNode,
    siblings: list[StrategyNode],
    group: GroupAttrs,
    identity: frozenset[str],
    environment: BuildEnvironment,
    read: frozenset[str] | None = None,
) -> StrategyNode:
    """A row stream built off rows finer than the identity its group declares
    (a filter of an item attribute sourced off the sale lines), deduplicated
    to that identity when an independent sibling's rows are at that finer row
    key too: paired on the planned keys alone, each of the stream's rows would
    meet each of the sibling's. Its outputs are functions of the identity, so
    nothing is lost. `identity` holds the keys the plan pairs the stream on;
    `read`, what the FINAL reads off it (a column it carries for no reader,
    `city` on a filter by `species`, is no output).

    Both reads are of rows, not columns: the resolved grain follows the
    datasource each scan resolved to, which stage 2 does not choose."""
    if (
        group.derivation in GROUPING_DERIVATIONS
        or group.derivation == Derivation.ROWSET
        or group.extent_spans
    ):
        return node
    keys = identity - {ALL_ROWS_ADDRESS}
    if not keys or not keys <= {o.address for o in node.usable_outputs}:
        return node
    closure = strict_fd_closure(environment, keys)
    finer = _resolved_grain(node) - closure
    # a sibling the stream is built on, or built on it, holds the same rows
    sibling_rows = set().union(
        *(
            _resolved_grain(other)
            for other in siblings
            if other is not node
            and not _derives_from(node, other)
            and not _derives_from(other, node)
        )
    )
    outputs = set(group.output_concepts)
    if read is not None:
        outputs &= read
    if not finer & sibling_rows or not outputs <= closure:
        return node
    kept = [
        o
        for o in node.usable_outputs
        if o.address in closure or o.granularity == Granularity.SINGLE_ROW
    ]
    return _forced_dedup(node, kept, environment, closure)
