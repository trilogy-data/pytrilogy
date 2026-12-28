"""A group's parents merged into what its generator reads: the pre-merge of
keyed parents and held lookup sides, a region aggregate's parents, and
the element filters joined beside them."""

from collections.abc import Mapping, Sequence

from trilogy.core.enums import Derivation, JoinType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_null_proofs import non_null_proofs
from trilogy.core.models.build.condition_utility import where_of
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.nodes import StrategyNode

from .constants import EdgeKind
from .edges import EdgeMap, edge_kind
from .grain_contract import (
    _filtered_rows,
    _input_contract_projection_grain,
    _renders_grouped,
    _satisfy_parent_projection_contract,
)
from .group_merge_aggregates import (
    _ParentMerge,
    _pre_merge_group_parents,
    _region_aggregate_parents,
)
from .group_merge_passengers import _drop_finer_passengers
from .group_parts import ParentBuild, _GroupBuild
from .models import GroupAttrs, JoinedRows
from .planned_key_sides import (
    SideOrigins,
    _origin_group,
    _planned_region_reads,
    side_members,
)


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
        [
            _supplied(parent, attrs[parent.group_id], rendered, environment)
            for parent in parent_builds
        ],
    )


def _supplied(
    parent: ParentBuild,
    group: GroupAttrs,
    rendered: Mapping[str, frozenset[str]],
    environment: BuildEnvironment,
) -> set[str]:
    """What a parent supplies its siblings: what its group renders. A filter
    renders a key of the grain it claims only off a row parent: built over
    aggregates alone it holds no source column its node lacks
    (`Filters.claimed_key_is_no_column`)."""
    held = set(rendered.get(parent.group_id, frozenset()))
    if group.derivation != Derivation.FILTER:
        return held
    built = {o.address for o in parent.node.usable_outputs}
    concepts = environment.concepts
    return {
        a
        for a in held
        if a in built or a not in concepts or concepts[a].derivation != Derivation.ROOT
    }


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


def _gated_beside_aggregates(
    m: _ParentMerge,
    merged: list[StrategyNode],
    atoms: list[BoolExpr],
) -> list[StrategyNode]:
    """A scalar's rows filtered before the aggregates over them join, as the
    aggregates filter theirs: one relation serves both."""
    attrs, gid = m.ctx.attrs, m.gid
    where = where_of(atoms)
    if (
        where is None
        or attrs[gid].derivation != Derivation.BASIC
        or attrs[gid].keeps_rejected_rows
        or any(where.existence_arguments)
    ):
        return merged
    groups = {id(p): _origin_group(p, m.origin) for p in merged}
    roots = [
        p
        for p in merged
        if (g := groups[id(p)]) is not None and attrs[g].derivation == Derivation.ROOT
    ]
    gated = roots + [
        p
        for p in merged
        if (g := groups[id(p)]) is not None
        and p not in roots
        and edge_kind(m.ctx.group_edges, g, gid) == EdgeKind.CONSTRAINT
    ]
    rows = {o.address for p in gated for o in p.usable_outputs}
    if (
        len(roots) != 1
        or len(gated) in (1, len(merged))
        or not {c.address for c in where.row_arguments} <= rows
    ):
        return merged
    beside = [p for p in merged if p not in gated]
    joined = _pre_merge_group_parents(m, gated)
    kept = _filtered_rows(joined, where, m.ctx.environment)
    if origin := groups[id(roots[0])]:
        m.origin[id(kept)] = origin
    return [kept, *beside]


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
    origin = SideOrigins(
        {id(node): pgid for pgid, node in ctx.built.items()}
        | {id(build.node): build.group_id for build in parent_builds}
    )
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
    merged = _gated_beside_aggregates(m, merged, atoms)
    parents = _pre_merge_group_parents(
        m, merged, JoinType.INNER if filter_scan else None
    )
    return parents, element_filters, outputs
