"""Stage 3/4 materialization for v4 discovery.

Stage 3 walks the group graph in topological order, hands each group's
already-built parents to its v4 generator, and stashes the resulting node.
ROOT groups delegate concrete datasource selection to `source_planning`.

Stage 4 assembles the FINAL sink by merging the minimum materialized
contributors that cover the mandatory outputs, then applies final-only
filters and output-grain deduping.

Parents are explicit, derived from the group graph's lineage edges;
generator dispatch lives in `v4_node_generators.dispatch.build_node`.

The stages live in their own modules, each owning one decision:
`plan_folds` (the inline fold), `build_cover` (the FINAL election),
`group_build` (stage 3) and `final_assembly` (stage 4). Shared reads sit
below them in `planned_keys`, `grain_contract`, `existence_wiring`,
`parent_folds`, `group_demand`, `group_parts` and `strategy_common`."""

from trilogy.core import graph as nx
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildWhereClause
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.processing.nodes import (
    StrategyNode,
)

from .build_cover import (
    _elect_build_cover,
)
from .constants import (
    FINAL_NODE_ID,
)
from .edges import (
    EdgeMap,
)
from .existence_wiring import (
    _CleanFeederCache,
)
from .final_assembly import _final_node
from .group_build import (
    _build_groups,
)
from .group_parts import (
    _GroupBuild,
)
from .history import V4History
from .models import (
    ExtentOwnership,
    GroupAttrs,
)
from .network_coalescing import axis_arms_delivered
from .plan_folds import (
    _build_plan_folds,
)
from .strategy_common import (
    _raise_if_unbuilt_group_owed,
)


def build_strategy_node(
    group_graph: nx.DiGraph,
    group_edges: EdgeMap,
    attrs: dict[str, GroupAttrs],
    mandatory_list: list[BuildConcept],
    environment: BuildEnvironment,
    g: ReferenceGraph,
    history: V4History,
    complete_partials: bool = True,
    staged_conditions: list[BuildWhereClause] | None = None,
    depth: int = 0,
    conditions: list[BuildWhereClause] | None = None,
    shown_totals: frozenset[str] = frozenset(),
) -> StrategyNode | None:
    """Walk groups in topological order, dispatching each to its v4 generator
    with explicit parent nodes. Returns the most-downstream built node, or
    None if nothing built. `depth` is the nesting of this plan inside rowset
    bodies, for trace indentation."""
    # whether a request may read a coalescing axis off one arm: decided once,
    # from the statement's shape
    arms_delivered = axis_arms_delivered(
        mandatory_list, environment, g.scope.datasources
    )
    order, readers, folds = _build_plan_folds(
        group_graph,
        group_edges,
        attrs,
        mandatory_list,
        environment,
        g,
        history,
        arms_delivered,
    )
    ownership = attrs[FINAL_NODE_ID].extent_ownership or ExtentOwnership()
    plan_scope = environment.span_scope
    cover = _elect_build_cover(
        group_graph,
        group_edges,
        attrs,
        mandatory_list,
        environment,
        order,
        folds,
        plan_scope,
    )
    unbuilt: dict[str, list[BuildConcept]] = {}
    ctx = _GroupBuild(
        group_graph,
        group_edges,
        attrs,
        mandatory_list,
        environment,
        g,
        history,
        complete_partials,
        staged_conditions,
        depth,
        arms_delivered,
        {},
        {},
        _CleanFeederCache(environment, g, history, conditions),
        unbuilt,
        cover.groups,
        readers,
        folds,
        cover.passthroughs,
        shown_totals,
    )
    _build_groups(ctx, order, plan_scope, ownership)
    _raise_if_unbuilt_group_owed(group_graph, attrs, ctx.built, unbuilt)
    return _final_node(ctx, cover, ownership, plan_scope)
