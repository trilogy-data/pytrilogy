"""A group's parents merged into what its generator reads: the pre-merge of
keyed parents and held lookup sides, a region aggregate's parents, and
the element filters joined beside them."""

from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
)
from dataclasses import dataclass
from dataclasses import replace as dc_replace
from typing import Any

from trilogy.core import graph as nx
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    Derivation,
    JoinType,
    Purpose,
)
from trilogy.core.models.build import (
    BoolExpr,
    BuildAggregateWrapper,
    BuildConcept,
    BuildFilterItem,
    BuildFunction,
    BuildGrain,
    generate_concept_name,
)
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.condition_utility import (
    membership_set_addresses,
    non_null_proofs,
    where_of,
)
from trilogy.core.processing.functional_dependency import (
    build_fd_closure,
    strict_fd_closure,
)
from trilogy.core.processing.nodes import (
    MergeNode,
    StrategyNode,
)
from trilogy.core.processing.nodes.base_node import (
    readable_outputs,
)

from .constants import (
    EdgeKind,
)
from .edges import (
    EdgeMap,
    edge_kind,
)
from .grain_contract import (
    _filter_built_columns,
    _forced_dedup,
    _input_contract_projection_grain,
    _renders_grouped,
    _rows_finer_than,
    _satisfy_parent_projection_contract,
)
from .group_parts import (
    ParentBuild,
    _GroupBuild,
    _project_basic_aggregate_inputs,
)
from .join_plan import plan_final_join
from .join_plan_model import JoinPlan
from .models import (
    GroupAttrs,
    JoinedRows,
    pairing_keys,
)
from .parent_folds import (
    _derives_from,
    _fold_constant_parents,
    _fold_passthrough_parents,
)
from .planned_keys import (
    _carry_planned_keys,
    _gates_alone,
    _held_groups,
    _join_elected_bridges,
    _origin_group,
    _planned_join,
    _planned_region_reads,
    _planned_side,
    _project_planned_keys,
    _region_reads_by_side,
    _side_columns,
    _side_cover,
    side_members,
)
from .region_reads import inline_arguments_taking_a_value, nameable
from .strategy_common import (
    _required_final_contract,
)


def _drop_finer_passengers(
    parents: list[StrategyNode],
    needed: set[str],
    input_grain: frozenset[str],
    attrs: dict[str, GroupAttrs],
    origin: dict[int, str],
    environment: BuildEnvironment,
    columns: Sequence[set[str]],
    reads: Sequence[frozenset[str]],
) -> list[StrategyNode]:
    """An unfiltered row scan finer than an aggregate's input grain, beside
    parents supplying everything it would, adds only its multiplicity: a
    re-sum of the summary's `count(tree_id)` by `(city, species)` joined to
    the trees counts each partial once per tree. Never beside a region's rows:
    the scan may be what pairs a member the others lack. A scan the WHERE
    filters is a passenger too when a root beside it applies the same atoms:
    the rows it keeps are the keys the other already kept
    (`Rollup.filtered_passenger_multiplies`). `columns` are what each parent
    emits, as stated (`_emitted_columns`), and `reads` the regions each reads
    (`_planned_region_reads`)."""
    if any(reads):
        return parents
    held = {id(p): cols for p, cols in zip(parents, columns)}
    kept = list(parents)
    for parent in parents:
        gid = _origin_group(parent, origin)
        if (
            gid is None
            or attrs[gid].derivation != Derivation.ROOT
            or not _rows_finer_than(parent, input_grain, environment)
        ):
            continue
        others = [p for p in kept if p is not parent]
        if not _filter_applied_beside(parent, gid, others, attrs, origin):
            continue
        supplied = set().union(*(held[id(p)] for p in others))
        own = {o.address for o in parent.usable_outputs} & needed
        if others and own <= supplied:
            kept = others
    return kept


def _filter_applied_beside(
    parent: StrategyNode,
    gid: str,
    others: list[StrategyNode],
    attrs: dict[str, GroupAttrs],
    origin: dict[int, str],
) -> bool:
    """`parent`'s row filter, if any, is applied by a root among `others`."""
    atoms = attrs[gid].condition_atoms
    if not atoms and parent.conditions is None:
        return True
    if not atoms:
        return False
    for other in others:
        ogid = _origin_group(other, origin)
        if (
            ogid is not None
            and attrs[ogid].derivation == Derivation.ROOT
            and all(atom in attrs[ogid].condition_atoms for atom in atoms)
        ):
            return True
    return False


def _drop_ancestor_parents(
    parents: list[StrategyNode], reads: Mapping[int, frozenset[str]]
) -> list[StrategyNode]:
    """Drop a parent that IS the relation another parent derives from.

    The planner can hand a consumer both a derived node and the very relation
    that node was built on, e.g. a virt-filter projection plus the row scan it
    filters. Merging them joins a node back to its own source, and once the
    consumer binds the shared columns to the source side, that source becomes
    load-bearing: a full extra pass over the row-grain relation to re-read
    columns the derived node already carries.

    Sound because the descendant's rows are all built FROM the ancestor, so
    matching them back on their shared columns is a 1:1 self-lookup that can
    neither filter nor fan out. The `<=` guard makes that exact: the
    descendant must already expose every column the ancestor would contribute,
    so dropping it removes a join and nothing else. Never a region's rows: a
    descendant that paired the ancestor on solid keys holds fewer rows.
    `reads` are the regions each parent reads, off its group
    (`_region_reads_by_side`)."""
    if len(parents) <= 1:
        return parents
    dropped: set[int] = set()
    for ancestor in parents:
        if id(ancestor) in dropped:
            continue
        ancestor_outputs = {c.address for c in ancestor.output_concepts}
        for descendant in parents:
            if descendant is ancestor or id(descendant) in dropped:
                continue
            if not ancestor_outputs <= {c.address for c in descendant.output_concepts}:
                continue
            if not reads[id(ancestor)] <= reads[id(descendant)]:
                continue
            if not _derives_from(descendant, ancestor):
                continue
            dropped.add(id(ancestor))
            break
    return [p for p in parents if id(p) not in dropped]


def _named_argument(argument: BuildFunction) -> BuildConcept:
    """A concept standing in for an inline aggregate argument, so the solid
    rows can carry its value through the join that pads them."""
    name = generate_concept_name(argument)
    return BuildConcept(
        name=name,
        canonical_name=name,
        datatype=argument.output_datatype,
        purpose=Purpose.PROPERTY,
        build_is_aggregate=False,
        derivation=Derivation.BASIC,
        lineage=argument,
        grain=BuildGrain(
            components={
                component
                for read in argument.concept_arguments
                if read.grain is not None
                for component in read.grain.components
            }
        ),
    )


def _name_inline_arguments(
    outputs: list[BuildConcept],
    primary_addrs: set[str],
    region_spans: frozenset[str],
    environment: BuildEnvironment,
) -> tuple[list[BuildConcept], frozenset[str]]:
    """Stand a concept in for each inline aggregate argument that takes a
    value on a padded row of a region joined on `region_spans` (`sum(coalesce(
    amount, 0))` under a ROLLUP the region's rows enter below), and return the
    rewritten outputs with the addresses named. `_project_basic_aggregate_inputs`
    then computes them on the solid rows, as it does a named argument."""
    keyspace = environment.span_scope.keyspace
    regions = keyspace.live_regions_within(region_spans)
    named: dict[int, BuildConcept] = {}
    rewritten: list[BuildConcept] = []
    for concept in outputs:
        if concept.address not in primary_addrs or not isinstance(
            concept.lineage, BuildAggregateWrapper
        ):
            rewritten.append(concept)
            continue
        taking = [
            argument
            for region in regions
            for argument in inline_arguments_taking_a_value(
                concept, region, keyspace, environment
            )
            if nameable(argument)
        ]
        if taking:
            for argument in taking:
                named.setdefault(id(argument), _named_argument(argument))
            function = dc_replace(
                concept.lineage.function,
                arguments=[
                    named.get(id(argument), argument)
                    for argument in concept.lineage.function.arguments
                ],
            )
            concept = dc_replace(
                concept, lineage=dc_replace(concept.lineage, function=function)
            )
        rewritten.append(concept)
    return rewritten, frozenset(c.address for c in named.values())


def _reads_only_values_defined_everywhere(atom: BoolExpr, keyspace: Keyspace) -> bool:
    """Every value the atom reads is defined on every region of the plan: a
    value pinned to the select's grain takes its fallback on a padded row,
    so `status is null` is false there however the row is joined, and the
    scan hosting the atom holds exactly its population."""
    arguments = list(atom.row_arguments)
    return bool(arguments) and all(
        arg.address in keyspace.keys_by_address
        and keyspace.defined_on(arg.address, region)
        for arg in arguments
        for region in keyspace.live_regions
    )


@dataclass(frozen=True)
class _PreMerge:
    """What a consumer's parents are merged against: the group plan they were
    built in and the columns each side renders."""

    environment: BuildEnvironment
    needed: set[str] | None
    carry_demands: Mapping[str, frozenset[str]]
    group_graph: nx.DiGraph | None
    built: dict[str, StrategyNode] | None
    attrs: dict[str, GroupAttrs] | None
    origin: dict[int, str] | None
    candidates: Sequence[str]
    bridges: Sequence[str]
    joined: Sequence[str]
    keying: frozenset[str]
    rendered: Mapping[str, frozenset[str]] | None
    narrowed: Mapping[int, frozenset[str]]


def _pruned_merge_parents(
    parents: list[StrategyNode],
    reads: Mapping[int, frozenset[str]],
    needed: set[str],
    absorbed: dict[int, list[StrategyNode]],
) -> list[StrategyNode]:
    """`parents` less the constant, passthrough and ancestor parents another
    covers; a passthrough's folds are recorded in `absorbed`."""
    parents = _fold_constant_parents(parents, needed)
    if len(parents) <= 1:
        return parents
    parents = _fold_passthrough_parents(parents, reads, absorbed)
    if len(parents) <= 1:
        return parents
    return _drop_ancestor_parents(parents, reads)


def _pre_merge_plan(
    parents: list[StrategyNode],
    ctx: _PreMerge,
    rows_absorbed: dict[int, list[StrategyNode]],
) -> JoinPlan | None:
    return _merge_plan(
        parents,
        ctx.attrs,
        ctx.origin,
        ctx.group_graph,
        ctx.bridges,
        ctx.needed,
        ctx.carry_demands,
        ctx.environment,
        rows_absorbed,
    )


def _keyed_parents(
    parents: list[StrategyNode],
    plan: JoinPlan,
    origin: dict[int, str],
    ctx: _PreMerge,
    absorbed: dict[int, list[StrategyNode]],
    rows_absorbed: dict[int, list[StrategyNode]],
) -> tuple[list[StrategyNode], dict[int, list[StrategyNode]]]:
    """The parents carrying, or projected to, the keys the plan joins them
    on, with their lookup sides held; and what each absorbed, by position."""
    environment = ctx.environment
    _carry_planned_keys(
        parents,
        origin,
        plan,
        environment,
        [_held_groups(parent, origin, rows_absorbed) for parent in parents],
    )
    before = parents
    parents = _project_planned_keys(
        parents,
        origin,
        plan,
        environment,
        [ctx.built[gid] for gid in ctx.candidates if ctx.built and gid in ctx.built],
    )
    rows_absorbed = _absorbed_by_position(before, parents, rows_absorbed)
    if ctx.attrs is None or ctx.rendered is None:
        return parents, rows_absorbed
    before = parents
    parents = _hold_lookup_sides(
        parents,
        ctx.attrs,
        origin,
        plan,
        ctx.needed,
        environment,
        [
            _side_columns(parent, origin, plan, ctx.rendered, ctx.narrowed, absorbed)
            for parent in parents
        ],
    )
    return parents, _absorbed_by_position(before, parents, rows_absorbed)


def _bridged_parents(
    parents: list[StrategyNode],
    plan: JoinPlan,
    built: dict[str, StrategyNode],
    ctx: _PreMerge,
) -> list[StrategyNode]:
    """`parents` joined to the bridges the plan elected."""
    return _join_elected_bridges(
        parents,
        [
            (_planned_side(built, gid), plan.keys_for(gid))
            for gid in plan.extras
            if gid in ctx.joined
        ],
        ctx.environment,
        frozenset(
            id(_planned_side(built, gid)) for gid in plan.extras if gid in ctx.keying
        ),
    )


def _planned_merge_join(
    parents: list[StrategyNode],
    plan: JoinPlan | None,
    origin: dict[int, str] | None,
    rows_absorbed: dict[int, list[StrategyNode]],
) -> dict[str, Any]:
    """The plan's join across `parents`, as MergeNode arguments."""
    if plan is None or origin is None:
        return {}
    return _planned_join(
        plan.across(
            [_held_groups(parent, origin, rows_absorbed) for parent in parents]
        ),
        {
            id(parent): (
                _held_groups(parent, origin, rows_absorbed)
                if side_members(parent, origin) is not None
                else None
            )
            for parent in parents
        },
    )


def _pre_merge_node(
    parents: list[StrategyNode],
    plan: JoinPlan | None,
    ctx: _PreMerge,
    rows_absorbed: dict[int, list[StrategyNode]],
    force_join_type: JoinType | None,
    preexisting_conditions: BoolExpr | None,
) -> MergeNode:
    origin, attrs = ctx.origin, ctx.attrs
    all_outputs = readable_outputs(parents)
    return MergeNode(
        input_concepts=all_outputs,
        output_concepts=all_outputs,
        environment=ctx.environment,
        parents=parents,
        force_join_type=force_join_type,
        preexisting_conditions=preexisting_conditions,
        gates=(
            _gate_sides(parents, origin, attrs, rows_absorbed)
            if origin is not None and attrs is not None
            else frozenset()
        ),
        # a region domain hosts its spans' extension rows: preserve it, and
        # the feeder only where it holds a value-NULL key
        host_stitch=any(p.region_spans for p in parents),
        **_planned_merge_join(parents, plan, origin, rows_absorbed),
    )


def _pre_merge_parents(
    parents: list[StrategyNode],
    environment: BuildEnvironment,
    reads: Mapping[int, frozenset[str]],
    carry_demands: Mapping[str, frozenset[str]] | None = None,
    needed: set[str] | None = None,
    group_graph: nx.DiGraph | None = None,
    built: dict[str, StrategyNode] | None = None,
    force_join_type: JoinType | None = None,
    preexisting_conditions: BoolExpr | None = None,
    attrs: dict[str, GroupAttrs] | None = None,
    origin: dict[int, str] | None = None,
    candidates: Sequence[str] = (),
    bridges: Sequence[str] = (),
    joined: Sequence[str] = (),
    keying: frozenset[str] = frozenset(),
    rendered: Mapping[str, frozenset[str]] | None = None,
    narrowed: Mapping[int, frozenset[str]] | None = None,
) -> list[StrategyNode]:
    """Collapse a multi-parent set into a single MergeNode that auto-joins
    on shared output concepts. Non-merging generators (GroupNode for
    aggregate/group_to, WindowNode, FilterNode) emit `joins=[]` and let the
    renderer pick one parent as base, so multi-parent without a merge
    yields `Referenced table "X" not found` binder errors when the SELECT
    references the dropped parent. Wrapping here keeps the generators
    simple and the join logic in one place.

    `force_join_type` overrides join inference; a caller merging in a FILTER
    scan (a WHERE-only root a constraint edge feeds this consumer) passes
    INNER, since a filter may only remove rows and a preserving join would
    re-admit the rows it rejects. `preexisting_conditions` are the request
    atoms the parents' groups already applied: the merge's typing must not
    null-extend the branch carrying one (as the FINAL merge already knows),
    or a declared-subset boundary FULL-joined to a filtered scan of its
    superset resurrects the rows the WHERE rejected."""
    if len(parents) <= 1:
        return parents
    absorbed: dict[int, list[StrategyNode]] = {}
    parents = _pruned_merge_parents(parents, reads, needed or set(), absorbed)
    if len(parents) <= 1:
        return parents
    ctx = _PreMerge(
        environment,
        needed,
        carry_demands or {},
        group_graph,
        built,
        attrs,
        origin,
        candidates,
        bridges,
        joined,
        keying,
        rendered,
        narrowed or {},
    )
    rows_absorbed = (
        _finer_absorbed(absorbed, parents, origin, attrs, environment)
        if origin is not None and attrs is not None
        else {}
    )
    plan = _pre_merge_plan(parents, ctx, rows_absorbed)
    if plan is not None and origin is not None:
        parents, rows_absorbed = _keyed_parents(
            parents, plan, origin, ctx, absorbed, rows_absorbed
        )
    # After widening, not before: a parent that has just been handed the join
    # key it was missing needs no bridge.
    if plan is not None and built is not None:
        parents = _bridged_parents(parents, plan, built, ctx)
    node = _pre_merge_node(
        parents, plan, ctx, rows_absorbed, force_join_type, preexisting_conditions
    )
    return [node]


def _gate_sides(
    parents: list[StrategyNode],
    origin: dict[int, str],
    attrs: dict[str, GroupAttrs],
    absorbed: Mapping[int, list[StrategyNode]],
) -> frozenset[int]:
    """The parents holding only WHERE aggregates' own groups, beside one
    holding a select-phase group: they gate its rows and add none."""
    phases = {
        id(parent): {
            _gates_alone(attrs[gid]) for gid in _held_groups(parent, origin, absorbed)
        }
        for parent in parents
    }
    if not any(False in held for held in phases.values()):
        return frozenset()
    return frozenset(key for key, held in phases.items() if held == {True})


def _row_grain(concepts: Iterable[BuildConcept]) -> frozenset[str]:
    """The keys of the rows `concepts` are read off: a filtered value's are
    its content's, as a filter claims the select's grain."""
    return frozenset().union(
        *(
            pairing_keys(source.grain.components if source.grain else ())
            for c in concepts
            for source in (
                [c.lineage.content]
                if isinstance(c.lineage, BuildFilterItem)
                and isinstance(c.lineage.content, BuildConcept)
                else [c]
            )
        )
    )


def _absorbed_by_position(
    before: list[StrategyNode],
    after: list[StrategyNode],
    absorbed: dict[int, list[StrategyNode]],
) -> dict[int, list[StrategyNode]]:
    """`absorbed` keyed by the nodes a one-for-one rewrite of the parents
    replaced each survivor with."""
    return {
        id(new): absorbed[id(old)]
        for old, new in zip(before, after, strict=True)
        if id(old) in absorbed
    }


def _emitted_columns(
    side: StrategyNode,
    origin: dict[int, str],
    attrs: dict[str, GroupAttrs],
    narrowed: Mapping[int, frozenset[str]],
) -> set[str]:
    """What a merge side emits, as stated: its groups' outputs, or what the
    consumer's input contract projected it to. Not what its groups could
    render: a dimension read by `order_id` renders `user_id` off the same
    rows, but supplies it only once something widens it to."""
    if id(side) in narrowed:
        return set(narrowed[id(side)])
    return set().union(
        *(attrs[gid].output_concepts for gid in side_members(side, origin) or ())
    )


def _hold_lookup_sides(
    parents: list[StrategyNode],
    attrs: dict[str, GroupAttrs],
    origin: dict[int, str],
    plan: JoinPlan,
    needed: set[str] | None,
    environment: BuildEnvironment,
    columns: list[set[str]],
) -> list[StrategyNode]:
    """A row step claiming a coarser grain than the rows it reads, paired on
    keys that hold that grain, is a lookup on them: it holds each of their
    rows once. Left one row per source row, every row of a key meets every
    other (a class by species off the trees beside the per-tree step it is
    joined to on species, #977). It keeps what the keys determine; anything
    finer the reader needs, another side has to supply, or it stays whole.

    `columns` are what each side holds (`_side_columns`); a side held before
    supplies only what its keys determine. Whether the built rows are finer
    than the keys is the one physical read: it follows the datasource the
    scan resolved to. A filtered value's step is held the same way: built per
    row, it repeats its value once per row of its key
    (`Filters.lookup_side_counts_once`)."""
    held = list(parents)
    for idx, parent in enumerate(parents):
        gid = _origin_group(parent, origin)
        if gid is None or not parent.parents:
            continue
        group, keys = attrs[gid], plan.keys_for(gid)
        # a membership's step holds its set's feeder as a parent: a dedup
        # over it would read the feeder's rows; a filtered row identity
        # (`tree_id ? c`) is no value of the keys it pairs on
        lookups = (
            (Derivation.BASIC, Derivation.FILTER)
            if not (parent.existence_concepts and _reads_a_set(group, environment))
            and _filtered_off_keys(group, keys, environment)
            else (Derivation.BASIC,)
        )
        # a `by *` total is one value on every row, whatever keys it rides
        determined = build_fd_closure(environment, keys | {ALL_ROWS_ADDRESS})
        if (
            group.derivation not in lookups
            or not keys
            or not group.grain_components
            or not group.grain_components <= determined
            or not _rows_finer_than(parent, keys, environment)
        ):
            continue
        supplied = set().union(*(c for j, c in enumerate(columns) if j != idx))
        wanted = columns[idx] if needed is None else columns[idx] & needed
        if wanted - determined - supplied:
            continue
        # the reader's row columns only this side outputs stay whole on it
        others = {
            o.address
            for j, p in enumerate(parents)
            if j != idx
            for o in p.usable_outputs
        }
        if (
            needed is not None
            and (needed & {o.address for o in parent.usable_outputs})
            - determined
            - others
        ):
            continue
        columns[idx] &= determined
        exposed = {o.address: o for o in parent.usable_outputs}
        concepts = [c for address, c in exposed.items() if address in determined]
        held[idx] = _forced_dedup(parent, concepts, environment, determined)
    return held


def _reads_a_set(group: GroupAttrs, environment: BuildEnvironment) -> bool:
    """A value of `group` filters on a membership. A set wired below it for
    another value (the WHERE's, a sibling filter's) is no feeder of its own
    (`Filters.held_lookup_beside_a_set`)."""
    return any(
        isinstance(lineage := environment.concepts[m].lineage, BuildFilterItem)
        and membership_set_addresses(lineage.where)
        for m in group.primary_members
    )


def _filtered_off_keys(
    group: GroupAttrs, keys: frozenset[str], environment: BuildEnvironment
) -> bool:
    """Every value `group` filters is a column it is paired on (`species ? c`
    beside `species`) or an aggregate, one value per group of its own grain
    (`Filters.aggregate_filter_counts_once`)."""
    return all(
        isinstance(lineage := environment.concepts[m].lineage, BuildFilterItem)
        and isinstance(lineage.content, BuildConcept)
        and (
            lineage.content.address in keys
            or lineage.content.derivation == Derivation.AGGREGATE
        )
        for m in group.primary_members
    )


def _merge_plan(
    parents: list[StrategyNode],
    attrs: dict[str, GroupAttrs] | None,
    origin: dict[int, str] | None,
    group_graph: nx.DiGraph | None,
    bridges: Sequence[str],
    needed: set[str] | None,
    carry_demands: Mapping[str, frozenset[str]],
    environment: BuildEnvironment,
    absorbed: Mapping[int, list[StrategyNode]] | None = None,
) -> JoinPlan | None:
    """A consumer's join plan over the groups its row parents came from, with
    the bridges stage 2 elected for it (`GroupAttrs.bridges`) as extras. A
    side merged below the consumer stands for the groups it joins; it takes no
    bridge, since its own merge joined what pairs them. A sibling folded into
    a side is one of its groups: its rows are the side's
    (`Filters.folded_rows_key_the_side`). None when a side is no group's:
    resolve discovers the keys."""
    if attrs is None or origin is None or group_graph is None:
        return None
    own = [side_members(parent, origin) for parent in parents]
    if any(m is None for m in own):
        return None
    member_sets = [_held_groups(parent, origin, absorbed or {}) for parent in parents]
    sides = [gid for m in member_sets for gid in sorted(m)]
    merged_below = sum(len(m or ()) for m in own) != len(parents)
    cover = _side_cover(attrs, sides, needed or set(), environment)
    return plan_final_join(
        group_graph,
        attrs,
        cover,
        [c for concepts in cover.values() for c in concepts],
        environment,
        _required_final_contract(attrs).authored_axes,
        split=frozenset(gid for gid in sides if sides.count(gid) > 1),
        contracted={gid: carry_demands.get(gid, frozenset()) for gid in sides},
        extras=() if merged_below else bridges,
        columns={
            gid: _filter_built_columns(environment, parent, attrs[gid].grain_components)
            for parent in parents
            if (gid := _origin_group(parent, origin)) is not None
            and attrs[gid].derivation == Derivation.FILTER
        },
    )


def _finer_absorbed(
    absorbed: Mapping[int, list[StrategyNode]],
    parents: list[StrategyNode],
    origin: dict[int, str],
    attrs: dict[str, GroupAttrs],
    environment: BuildEnvironment,
) -> dict[int, list[StrategyNode]]:
    """Of the siblings folded into each parent, those whose rows are finer
    than the parent's own groups: the side holds those rows, keyed by their
    grain. One its own grain determines adds no row to pair."""
    out: dict[int, list[StrategyNode]] = {}
    for parent in parents:
        grain = strict_fd_closure(
            environment,
            frozenset().union(
                *(
                    pairing_keys(attrs[g].grain_components)
                    for g in side_members(parent, origin) or ()
                )
            ),
        )
        finer = [
            node
            for node in absorbed.get(id(parent), [])
            if _origin_group(node, origin) is not None
            and not _row_grain(node.output_concepts) <= grain
        ]
        if finer:
            out[id(parent)] = finer
    return out


def _apply_input_contracts(
    parent_builds: list[ParentBuild],
    attrs: dict[str, GroupAttrs],
    group_attrs: GroupAttrs,
    needed: set[str],
    rendered: Mapping[str, frozenset[str]],
    environment: BuildEnvironment,
) -> list[StrategyNode]:
    parent_group_ids = {parent.group_id for parent in parent_builds}
    projection_grain_components = _input_contract_projection_grain(
        group_attrs, parent_group_ids
    )
    return _satisfy_parent_projection_contract(
        [parent.node for parent in parent_builds],
        [
            attrs[parent.group_id].shapes_rows or _renders_grouped(parent.node)
            for parent in parent_builds
        ],
        needed,
        projection_grain_components,
        environment,
        [set(rendered.get(parent.group_id, frozenset())) for parent in parent_builds],
    )


def _element_filters(
    parents: list[StrategyNode],
    parent_builds: Sequence["ParentBuild"],
    group: GroupAttrs,
    group_edges: EdgeMap,
    gid: str,
) -> list[StrategyNode]:
    """Constraint parents of an unnest that hold its elements (a condition
    copy of the unnest, filtering `group_region = 1`). Their rows are elements,
    not the rows the unnest expands: merged in before it, they pair with the
    array's rows on nothing; they join the elements after."""
    members = set(group.primary_members)
    out = []
    for parent, build in zip(parents, parent_builds):
        if edge_kind(group_edges, build.group_id, gid) != EdgeKind.CONSTRAINT:
            continue
        if members & {o.address for o in parent.output_concepts}:
            out.append(parent)
    return out


@dataclass(frozen=True)
class _ParentMerge:
    """What merging one group's parents reads: the node each parent came
    from (`origin`, grown as a region's projection is built), the outputs an
    input contract narrowed a parent to, and the request atoms its parents
    already applied."""

    gid: str
    ctx: _GroupBuild
    needed: set[str]
    carry_demands: dict[str, frozenset[str]]
    candidates: list[str]
    origin: dict[int, str]
    narrowed: dict[int, frozenset[str]]
    applied: BoolExpr | None


def _pre_merge_group_parents(
    m: _ParentMerge,
    parents: list[StrategyNode],
    force_join_type: JoinType | None = None,
) -> list[StrategyNode]:
    """`_pre_merge_parents` over parents of the group `m` merges."""
    ctx = m.ctx
    a = ctx.attrs[m.gid]
    return _pre_merge_parents(
        parents,
        ctx.environment,
        _region_reads_by_side(ctx.group_graph, ctx.attrs, parents, m.origin),
        carry_demands=m.carry_demands,
        needed=m.needed,
        group_graph=ctx.group_graph,
        built=ctx.built,
        force_join_type=force_join_type,
        preexisting_conditions=m.applied,
        attrs=ctx.attrs,
        origin=m.origin,
        candidates=m.candidates,
        bridges=a.bridges,
        joined=a.joined_bridges,
        keying=a.keying_bridges,
        rendered=ctx.folds.rendered,
        narrowed=m.narrowed,
    )


def _region_aggregate_parents(
    m: _ParentMerge,
    parent_builds: list[ParentBuild],
    parents: list[StrategyNode],
    reads: list[frozenset[str]],
    domains: list[StrategyNode],
    outputs: list[BuildConcept],
) -> tuple[list[StrategyNode], list[BuildConcept]]:
    """The parents of an aggregate evaluated OVER a region: its row-stream
    arguments are computed on the solid rows first, then the region's rows
    (`domains`) pad them. Returns them with the outputs, inline arguments
    named."""
    gid, ctx, origin = m.gid, m.ctx, m.origin
    group_edges, attrs, environment = ctx.group_edges, ctx.attrs, ctx.environment
    primary_addrs = set(attrs[gid].primary_members)

    # an aggregate evaluated OVER a region: its row-stream
    # arguments are computed on the solid rows first, then the
    # region's rows pad them.
    domain_spans: frozenset[str] = frozenset().union(*reads)
    # a condition feeder keyed by the span (`count(return_id) by
    # item_sk = 0`) is a value per member of the region: it joins
    # the united rows, not the solid stream, or a member the solid
    # stream lacks (an item with returns and no sale) is padded
    # past it and reads its count as 0. So does one value for the
    # whole statement (`avg(bal) by *`), NULL on a padded row when
    # it rides the solid stream
    feeders = [
        p
        for p, build in zip(parents, parent_builds)
        if p not in domains
        and edge_kind(group_edges, build.group_id, gid) == EdgeKind.CONSTRAINT
        and attrs[build.group_id].grain_components
        and attrs[build.group_id].grain_components <= domain_spans | {ALL_ROWS_ADDRESS}
    ]
    solid_parents = [p for p in parents if p not in domains and p not in feeders]
    solid = _pre_merge_group_parents(m, solid_parents)
    outputs, named_arguments = _name_inline_arguments(
        outputs, primary_addrs, domain_spans, environment
    )
    projected = _project_basic_aggregate_inputs(
        outputs,
        primary_addrs,
        solid,
        ctx.folds.render(
            build.group_id
            for p, build in zip(parents, parent_builds)
            if p not in domains and p not in feeders
        ),
        environment,
        region_spans=domain_spans,
        named=named_arguments,
    )
    # the projection is a copy of one planned group's rows: it is
    # that group's side of the merge with the domain
    if len(solid) == 1 and (solid_gid := _origin_group(solid[0], origin)) is not None:
        origin.update((id(p), solid_gid) for p in projected)
    parents = projected + domains + feeders
    return parents, outputs


def _feeds_filter_scan(
    gid: str, parent_builds: list[ParentBuild], ctx: _GroupBuild
) -> bool:
    """Whether a WHERE-only root scan a constraint edge feeds into this
    consumer: a filter on the input rows, it may only remove them, so the
    merge is INNER."""
    return any(
        ctx.attrs[parent.group_id].derivation == Derivation.ROOT
        and edge_kind(ctx.group_edges, parent.group_id, gid) == EdgeKind.CONSTRAINT
        for parent in parent_builds
    )


def _contracted_parents(
    gid: str, ctx: _GroupBuild, parent_builds: list[ParentBuild], needed: set[str]
) -> list[StrategyNode]:
    a = ctx.attrs[gid]
    # the joined rows read each rowset at its own row grain: no contract
    # projects them
    if a.joined_rows == JoinedRows.HOST:
        return [build.node for build in parent_builds]
    return _apply_input_contracts(
        parent_builds, ctx.attrs, a, needed, ctx.folds.rendered, ctx.environment
    )


def _merge_applied_atoms(
    derivation: Derivation | None,
    parent_builds: list[ParentBuild],
    attrs: dict[str, GroupAttrs],
    keyspace: Keyspace,
) -> BoolExpr | None:
    """The request atoms a merge of these parents may claim as applied."""
    # A ROOT scan hosting a null-rejecting request atom emits exactly
    # the atom's population, so the merge may claim it. A grouping
    # parent applies the atom to its INPUT rows and its output claims
    # nothing (the FINAL still gates); an `is null` atom is satisfied
    # by the padding a preserving join adds, unless what it reads is
    # defined on every row (a pinned value), where it is as exact. A
    # window reads its rows before FINAL can gate them, so its merge
    # knows a grouping parent's atoms as FINAL's does
    # (`Filters.window_reads_gated_rows`).
    applied_atoms = where_of(
        [
            atom
            for parent in parent_builds
            if derivation == Derivation.WINDOW
            or attrs[parent.group_id].derivation == Derivation.ROOT
            for atom in attrs[parent.group_id].condition_atoms
            if derivation == Derivation.WINDOW
            or non_null_proofs(atom)
            or _reads_only_values_defined_everywhere(atom, keyspace)
        ]
    )
    return applied_atoms.conditional if applied_atoms else None


def _merge_parents(
    gid: str,
    ctx: _GroupBuild,
    parent_builds: list[ParentBuild],
    outputs: list[BuildConcept],
    needed: set[str],
    atoms: list[BoolExpr],
    carry_demands: dict[str, frozenset[str]],
    candidates: list[str],
) -> tuple[list[StrategyNode], list[StrategyNode], list[BuildConcept]]:
    """A group's parents merged into what its generator reads, with the
    element filters an unnest joins after it and the outputs (an aggregate
    over a region names its inline arguments)."""
    group_graph, attrs, environment = ctx.group_graph, ctx.attrs, ctx.environment
    a = attrs[gid]
    derivation = a.derivation
    filter_scan = _feeds_filter_scan(gid, parent_builds, ctx)
    parents = _contracted_parents(gid, ctx, parent_builds, needed)
    narrowed = {
        id(parent): frozenset(o.address for o in parent.usable_outputs)
        for parent, build in zip(parents, parent_builds)
        if parent is not build.node
    }
    origin = {id(node): pgid for pgid, node in ctx.built.items()} | {
        id(build.node): build.group_id for build in parent_builds
    }
    if derivation == Derivation.AGGREGATE and a.aggregate_input_grain and not atoms:
        parents = _drop_finer_passengers(
            parents,
            needed,
            a.aggregate_input_grain,
            attrs,
            origin,
            environment,
            [_emitted_columns(p, origin, attrs, narrowed) for p in parents],
            _planned_region_reads(group_graph, attrs, parents, origin),
        )
    applied = _merge_applied_atoms(
        derivation, parent_builds, attrs, environment.span_scope.keyspace
    )
    m = _ParentMerge(
        gid, ctx, needed, carry_demands, candidates, origin, narrowed, applied
    )
    # a parent holds a region's rows when it reads its domain, the
    # domain itself or a derivation over what it carries (`upper(name)`)
    reads = _planned_region_reads(group_graph, attrs, parents, origin)
    domains = [p for p, read in zip(parents, reads) if read]
    if derivation == Derivation.AGGREGATE and domains:
        parents, outputs = _region_aggregate_parents(
            m, parent_builds, parents, reads, domains, outputs
        )
    element_filters: list[StrategyNode] = (
        _element_filters(parents, parent_builds, a, ctx.group_edges, gid)
        if derivation == Derivation.UNNEST
        else []
    )
    merged = [p for p in parents if p not in element_filters]
    parents = _pre_merge_group_parents(
        m, merged, JoinType.INNER if filter_scan else None
    )
    return parents, element_filters, outputs
