"""The bridges FINAL's merge joins: padding streams paired inside a bridge and
re-sourced root bridges."""

from collections.abc import Callable, Sequence

from trilogy.constants import logger
from trilogy.core.enums import Derivation
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functional_dependency import build_fd_determines_all
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.join_resolution import PlannedPairs
from trilogy.core.processing.nodes import GroupNode, MergeNode, SelectNode, StrategyNode
from trilogy.core.processing.nodes.base_node import region_reads
from trilogy.utility import unique

from .final_merge_roots import _resourced_root_contributor
from .final_parts import _FinalAssembly
from .group_parts import RootRequest
from .history import V4History
from .join_plan_model import JoinPlan, PairingKind
from .models import GroupAttrs
from .planned_key_sides import _join_elected_bridges, _planned_side, side_members
from .strategy_common import _concepts_at, _iter_strategy_nodes, _leaf_datasources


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
    spans = {id(p): own for p, own in zip(parents, reads)}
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
            # dropped them. Its rows are there too when the merge reads a link
            # of `other`'s chain: the links share one dimension join.
            read = spans[id(other)]
            in_merge = (
                bool(carried)
                and (not read or bool(read & region_reads(merge)))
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
