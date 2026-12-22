"""A statement's planned node: discovery, connectivity and unresolved-output
checks, the HAVING wrap and the ORDER BY carry."""

from typing import Any, NoReturn

from trilogy.constants import logger
from trilogy.core.enums import (
    BooleanOperator,
    Derivation,
    FunctionClass,
    FunctionType,
    JoinType,
)
from trilogy.core.exceptions import (
    DisconnectedConceptsException,
    InvalidSyntaxException,
    UnresolvableQueryException,
)
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.author.lineage import MultiSelectLineage, SelectLineage
from trilogy.core.models.build.concept import BuildConcept, BuildConceptArgs, BuildGrain
from trilogy.core.models.build.conditions import (
    BuildBetween,
    BuildComparison,
    BuildConditional,
    BuildHavingClause,
    BuildParenthetical,
    BuildSubselectComparison,
    BuildWhereClause,
)
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import (
    BuildCaseElse,
    BuildCaseSimpleWhen,
    BuildCaseWhen,
    BuildFunction,
    BuildOrderItem,
)
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildOrderBy,
    BuildRowsetItem,
    BuildSelectLineage,
)
from trilogy.core.models.core import arg_to_datatype
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.padding import (
    padding_scope,
    pads_allowed,
    statement_pads,
)
from trilogy.core.populations import scope_totals
from trilogy.core.processing import plan_trace
from trilogy.core.processing.aggregate_rollup import elect_partials
from trilogy.core.processing.concept_strategies_v4 import (
    V4History,
    append_existence_check,
)
from trilogy.core.processing.concept_strategies_v4 import (
    search_concepts as search_concepts_v4,
)
from trilogy.core.processing.consumer_proofs import narrow_for_consumers
from trilogy.core.processing.disconnected_components import connectivity_map
from trilogy.core.processing.disconnected_errors import (
    raise_if_disconnected_for,
    raise_if_filter_disconnected,
    raise_if_where_outside_partitions,
    raise_if_where_population_split,
)
from trilogy.core.processing.node_generators.presence_probe import (
    having_presence_probes,
)
from trilogy.core.processing.node_generators.select_helpers.datasource_injection import (
    describe_incomplete_partitions,
)
from trilogy.core.processing.nodes import SelectNode, StrategyNode
from trilogy.core.processing.statement_scope import generate_scope_graph
from trilogy.core.query_build_caches import (
    _baseline_factory,
    _session_build_caches,
    _shared_baseline,
)
from trilogy.core.statements.author import MultiSelectStatement, SelectStatement
from trilogy.hooks.base_hook import BaseHook
from trilogy.utility import assume_unique, unique

LOGGER_PREFIX = "[QUERY BUILD]"


def _carry_order_by_concepts(
    build_statement: BuildSelectLineage | BuildMultiSelectLineage,
) -> set[str]:
    """Pull `union(...)`/multiselect ORDER BY columns into the query grain so a
    single group node keeps them.

    A plain order-by concept renders from whichever CTE exposes it. A union /
    multiselect output column renders via `find_source`, which resolves only at
    the union node, so once an outer aggregate groups it away no downstream CTE
    can map it.

    Such a column is always an alias-source of a selected transform (author
    validation keeps order-by within outputs plus alias-sources), so it is 1:1
    with a grain key: adding it to the grain as a hidden output keeps the group a
    single node instead of sourcing it as a finer optional joined back through
    an enrichment merge.

    Returns the union columns carried for a rowset handle in the ORDER BY."""
    if not isinstance(build_statement, BuildSelectLineage):
        return set()
    if not build_statement.order_by:
        return set()
    output_addresses = {c.address for c in build_statement.output_components}
    carry: dict[str, BuildConcept] = {}
    union_columns: set[str] = set()
    for item in build_statement.order_by.items:
        for c in item.concept_arguments:
            # Already projected (directly, or as the rowset handle the order-by
            # names): it renders from the output, no carry needed.
            if c.address in output_addresses:
                continue
            target = _find_source_target(c)
            if target is not None:
                if target.address not in output_addresses:
                    carry.setdefault(target.address, target)
                    if target is not c:
                        union_columns.add(target.address)
                continue
            # A rowset output referenced in ORDER BY but consumed only inside a
            # projected scalar is sourced into the final node's parent without
            # becoming a final group key, so the engine rejects it as not in
            # GROUP BY. Carry it into the grain as a hidden output. Only safe
            # when the select grain determines it; a finer measure has no single
            # value per output row, so ordering by it is ambiguous.
            if c.derivation == Derivation.ROWSET:
                if c.grain.issubset(build_statement.grain):
                    carry.setdefault(c.address, c)
                else:
                    raise InvalidSyntaxException(
                        f"ORDER BY references '{c.address}', a measure at a finer "
                        f"grain ({c.grain}) than the select grain "
                        f"({build_statement.grain}); it has no single value per "
                        f"output row. Project it (prefix with `--` to keep it out "
                        f"of the rows) and order by that alias instead."
                    )
    if not carry:
        return union_columns
    build_statement.selection = build_statement.selection + list(carry.values())
    build_statement.hidden_components = build_statement.hidden_components | set(carry)
    build_statement.grain = build_statement.grain + BuildGrain.from_concepts(
        list(carry.values())
    )
    return union_columns


def _find_source_target(concept: BuildConcept) -> BuildConcept | None:
    """The union column an order-by concept ultimately renders from, or None.

    A `union(...)`/multiselect output column renders through `find_source`,
    which resolves only at the union node, so unlike a plain column it cannot
    be referenced from a downstream CTE once grouped away. Walk through a
    rowset handle to the union column it wraps and return the concept to carry
    into the grain; a plain concept returns None."""
    lineage = concept.lineage
    if isinstance(lineage, BuildMultiSelectLineage):
        return concept
    if isinstance(lineage, BuildRowsetItem):
        # A handle whose own rowset IS the union/multiselect renders via
        # find_source at the union node: carry the inner union column it wraps.
        if isinstance(lineage.rowset.select, MultiSelectLineage):
            return _find_source_target(lineage.content)
        # A plain SELECT/aggregate rowset over a union rowset materializes this
        # grain column as a real output of its own node. Recursing to the inner
        # union column would split the carried key off the outer rowset's node
        # and disconnect the query, so carry THIS handle instead, and only when
        # it ultimately wraps a union column that needs the carry at all.
        if _find_source_target(lineage.content) is not None:
            return concept
        return None
    return None


def _demand_order_by_leaves(ds: StrategyNode, order_by: BuildOrderBy) -> None:
    """A plain ORDER BY arg that is only an alias-source of a projected derived
    output (`order by channel` with `lower(channel) as chan` projected) must be
    in the final node's source map, and the contract-projected FINAL slices such
    columns off. Carry them from the parents as inputs only: an output would
    enter the final GROUP BY and change the dedup grain."""
    if not ds.parents:
        return
    known = {c.address for c in ds.output_concepts} | {
        c.address for c in ds.input_concepts
    }
    parent_outputs = {
        c.address for parent in ds.parents for c in parent.output_concepts
    }
    carry = unique(
        [
            c
            for item in order_by.items
            for c in item.concept_arguments
            if c.address not in known and c.address in parent_outputs
        ],
        "address",
    )
    if not carry:
        return
    # The parent must expose the column PLAINLY: `resolve_concept_map` skips a
    # parent output the parent itself hides, so a FINAL-hidden carry key never
    # reaches the final node's source map.
    carry_addrs = {c.address for c in carry}
    for parent in ds.parents:
        parent_hidden = set(parent.hidden_concepts or set())
        unhide = carry_addrs & parent_hidden
        if unhide and {c.address for c in parent.output_concepts} & unhide:
            parent.hidden_concepts = parent_hidden - unhide
            parent.rebuild_cache()
    ds.input_concepts = assume_unique(ds.input_concepts + carry)


def _scalar_order_leaves(
    expr: Any, outputs: set[str], source_map: dict[str, Any]
) -> list[BuildConcept] | None:
    """Leaf concepts of a purely scalar ORDER BY expression as the final node
    renders it. A concept the node outputs is a group key or aggregate and ends
    the walk; one it neither outputs nor sources re-renders from its lineage.
    CASE arms and comparisons are walked as scalars. None when the expression
    holds an aggregate, window or subselect, which already evaluates in group
    scope."""
    leaves: list[BuildConcept] = []
    stack: list[Any] = [expr]
    seen: set[str] = set()
    while stack:
        node = stack.pop()
        if isinstance(node, BuildConcept):
            if (
                node.address not in outputs
                and node.lineage is not None
                and not source_map.get(node.address)
                and node.address not in seen
            ):
                seen.add(node.address)
                stack.append(node.lineage)
                continue
            leaves.append(node)
        elif isinstance(node, BuildParenthetical):
            stack.append(node.content)
        elif isinstance(node, BuildFunction):
            if node.operator in FunctionClass.AGGREGATE_FUNCTIONS.value:
                return None
            stack.extend(node.arguments)
        elif isinstance(node, BuildCaseWhen):
            stack.extend((node.comparison, node.expr))
        elif isinstance(node, BuildCaseSimpleWhen):
            stack.extend((node.value_expr, node.expr))
        elif isinstance(node, BuildCaseElse):
            stack.append(node.expr)
        elif isinstance(node, BuildSubselectComparison):
            return None
        elif isinstance(node, (BuildComparison, BuildConditional)):
            stack.extend((node.left, node.right))
        elif isinstance(node, BuildConceptArgs):
            return None
    return leaves


def _group_safe_ordering(
    final: QueryDatasource, order_by: BuildOrderBy
) -> BuildOrderBy:
    """A grouped final node may only order by its group keys and aggregates. A
    scalar order expression over a leaf the node reads but does not output
    (`order by channel` with only `lower(channel) as chan` projected) is
    wrapped in min(): a no-op for a leaf the group determines, otherwise each
    group orders by its minimum member. The renderer collapses min(x) to x when
    the node ends up ungrouped.

    An ungrouped wrap over one grouped parent (the HAVING select) orders in
    that parent's scope: its outputs are group-safe, and any other leaf is
    only reachable once the wrap folds into the group, so it is wrapped the
    same way."""
    outputs = {c.address for c in final.output_concepts}
    safe = set(outputs)
    if not final.group_required:
        parent = final.datasources[0] if len(final.datasources) == 1 else None
        if not isinstance(parent, QueryDatasource) or not parent.group_required:
            return order_by
        safe |= {c.address for c in parent.output_concepts}
    items: list[BuildOrderItem] = []
    for item in order_by.items:
        leaves = _scalar_order_leaves(item.expr, outputs, final.source_map)
        if (
            leaves is None
            or all(c.address in safe for c in leaves)
            or not isinstance(
                item.expr,
                (
                    BuildConcept,
                    BuildFunction,
                    BuildParenthetical,
                    BuildComparison,
                    BuildConditional,
                ),
            )
        ):
            items.append(item)
            continue
        expr = item.expr
        if isinstance(expr, (BuildComparison, BuildConditional)):
            expr = BuildParenthetical(content=expr)
        items.append(
            BuildOrderItem(
                expr=BuildFunction(
                    operator=FunctionType.MIN,
                    arguments=[expr],
                    output_data_type=arg_to_datatype(expr),
                ),
                order=item.order,
            )
        )
    return BuildOrderBy(items=items)


def _raise_if_disconnected(
    build_statement: BuildSelectLineage | BuildMultiSelectLineage,
    build_environment: BuildEnvironment,
    graph: ReferenceGraph,
    conditions: BuildWhereClause | None,
    carried: set[str],
    comp_of: dict[str, int],
) -> None:
    """Raise the typed subgraph error when this select's required concepts (outputs
    + WHERE row args) span unconnected reference-graph components. Delegates to the
    shared ``raise_if_disconnected_for`` so the top-level and nested-rowset checks
    stay one code path."""
    # A union column `_carry_order_by_concepts` hid for an ORDER BY over a
    # rowset handle renders at the union node the handle wraps: for
    # connectivity it IS the handle, which the visible outputs already reach.
    # An existence subselect (`x in (<set>)`) is its own resolution scope,
    # planned as an independent query, so its RHS concepts (with any FILTER's
    # hidden content/condition concepts surfaced) must be connected on their
    # own. A correlated filter across unmerged models (`b ? b = a`) otherwise
    # plans a FROM-less feeder that fails at render.
    existence = [
        list(group)
        for group in (conditions.existence_arguments if conditions else None) or ()
        if group
    ]
    raise_if_disconnected_for(
        [c for c in build_statement.output_components if c.address not in carried],
        conditions,
        build_environment,
        graph,
        line_number=_statement_line(build_statement),
        comp_of=comp_of,
    )
    for group in existence:
        raise_if_filter_disconnected(group, build_environment, graph, comp_of=comp_of)


def _statement_line(
    build_statement: BuildSelectLineage | BuildMultiSelectLineage,
) -> int | None:
    return (
        build_statement.meta.line_number
        if isinstance(build_statement, BuildSelectLineage)
        else None
    )


def _check_connectivity(
    build_statement: BuildSelectLineage | BuildMultiSelectLineage,
    build_environment: BuildEnvironment,
    graph: ReferenceGraph,
    conditions: BuildWhereClause | None,
    carried: set[str],
) -> None:
    """A WHERE on an unrelated model would otherwise be silently cross-joined
    (`ON 1=1`) into the output instead of surfacing the typed subgraph error.
    Crossjoinable concepts are skipped, so valid cross-joins (scalar
    aggregates, constants) still resolve."""
    # every gate below reads the same graph with nothing excluded
    comp_of = connectivity_map(build_environment, graph)
    _raise_if_disconnected(
        build_statement, build_environment, graph, conditions, carried, comp_of
    )
    # Single-row outputs are skipped as crossjoinable by the connectivity
    # checks, so an output no join relates to the WHERE would otherwise plan as
    # an unfiltered cross join under an EXISTS gate.
    try:
        raise_if_where_population_split(
            list(build_statement.output_components),
            conditions,
            build_environment,
            graph,
            comp_of,
            line_number=_statement_line(build_statement),
        )
    except DisconnectedConceptsException:
        # a WHERE outside every partial's scope strands the outputs too
        raise_if_where_outside_partitions(
            list(build_statement.output_components), conditions, build_environment
        )
        raise


def _raise_unresolved(
    build_statement: BuildSelectLineage | BuildMultiSelectLineage,
    build_environment: BuildEnvironment,
    graph: ReferenceGraph,
    conditions: BuildWhereClause | None,
    unbuilt_reason: str | None,
) -> NoReturn:
    raise_if_where_outside_partitions(
        list(build_statement.output_components), conditions, build_environment
    )
    # FILTER outputs hide their condition concepts; re-check reachability with
    # them surfaced so a filter whose condition can't be related to the value it
    # filters reports the standard disconnected-subgraphs error.
    raise_if_filter_disconnected(
        build_statement.output_components,
        build_environment,
        graph,
        extra_required=list(conditions.row_arguments) if conditions else None,
    )
    error_strings = [
        f"{c.address}<{c.purpose}>{c.derivation}>"
        for c in build_statement.output_components
    ]
    reason = f" {unbuilt_reason}" if unbuilt_reason else ""
    raise UnresolvableQueryException(
        f"Could not resolve connections for query with output {error_strings} "
        f"from current model.{reason}"
    )


def _having_conditions(
    ds: StrategyNode, having: BuildHavingClause
) -> (
    BuildSubselectComparison
    | BuildComparison
    | BuildConditional
    | BuildParenthetical
    | BuildBetween
):
    """Fold the merge's own conditions into the HAVING wrap only when the wrap
    can express them: a FINAL-deferred WHERE can reference a filter arg the
    merge carries as a hidden JOIN input without projecting it, and re-stated
    above the projection that arg re-derives by lineage into a base column the
    wrap cannot see. Left unfolded, the merge renders its WHERE at its own
    layer, where the column exists."""
    usable_addrs = {c.address for c in ds.usable_outputs}
    if ds.conditions and all(
        arg.address in usable_addrs
        for arg in BuildWhereClause(conditional=ds.conditions).row_arguments
    ):
        return BuildConditional(
            left=ds.conditions, right=having.conditional, operator=BooleanOperator.AND
        )
    return having.conditional


def _having_wrap(
    ds: StrategyNode,
    build_statement: BuildSelectLineage | BuildMultiSelectLineage,
    build_environment: BuildEnvironment,
    graph: ReferenceGraph,
    history: V4History,
) -> StrategyNode:
    having = build_statement.having_clause
    if not having:
        return ds
    wrapped = SelectNode(
        output_concepts=build_statement.output_components,
        input_concepts=ds.usable_outputs,
        parents=[ds],
        environment=ds.environment,
        partial_concepts=ds.partial_concepts,
        conditions=_having_conditions(ds, having),
    )
    # Source any existence (`x in <set>`) args onto the HAVING-carrying node
    # so the membership subselect has a CTE to reference. Idempotent. The
    # query WHERE is threaded so the membership's aggregates filter
    # pre-aggregation (matching the output path), not over the whole
    # universe.
    append_existence_check(
        wrapped,
        build_environment,
        graph,
        having,
        history,
        conditions=build_statement.where_clause,
    )
    return wrapped


def _finish_query_node(
    ds: StrategyNode, build_statement: BuildSelectLineage | BuildMultiSelectLineage
) -> None:
    narrow_for_consumers(ds)
    if build_statement.order_by:
        _demand_order_by_leaves(ds, build_statement.order_by)
    ds.hidden_concepts = set(ds.hidden_concepts or set()) | set(
        build_statement.hidden_components
    )
    if build_statement.order_by:
        ds.ordering = _group_safe_ordering(ds.rebuild_cache(), build_statement.order_by)
    ds.rebuild_cache()


def _raise_if_partial_outputs(
    ds: StrategyNode,
    build_statement: BuildSelectLineage | BuildMultiSelectLineage,
    graph: ReferenceGraph,
) -> None:
    requested = {
        c.address
        for c in build_statement.output_components
        if c.address not in build_statement.hidden_components
    }
    partial_requested = requested & {c.address for c in ds.partial_concepts}
    if not partial_requested:
        return
    detail = describe_incomplete_partitions(
        list(graph.scope.datasources),
        [c for c in ds.partial_concepts if c.address in partial_requested],
        graph.scope.excluded_enum_values,
    )
    raise UnresolvableQueryException(
        f"Query is unresolvable: no complete sources found for output concepts"
        f" {partial_requested}. These concepts could only be resolved from partial sources."
        + (f" {detail}" if detail else "")
    )


def _plan_query_node(
    build_statement: BuildSelectLineage | BuildMultiSelectLineage,
    build_environment: BuildEnvironment,
    graph: ReferenceGraph,
    conditions: BuildWhereClause | None,
    history: V4History,
    carried: set[str],
    staged_conditions: list[BuildWhereClause] | None = None,
) -> StrategyNode:
    """Discovery entrypoint: plan `build_statement`, then wrap the result with
    the statement's HAVING, ORDER BY and hidden components.

    The planner returns a fully-grouped FINAL node that may have promoted grain
    keys to hidden, so the statement's hidden components are merged into the
    node's own hidden set rather than replacing it."""
    _check_connectivity(build_statement, build_environment, graph, conditions, carried)
    # Inherit the outer resolution's build caches, chiefly `scoped_joins` (the
    # query-scoped JOIN merges). Sub-selects (rowsets, multiselect arms)
    # materialize their own build env via these caches; a fresh BuildCaches
    # would drop the merges and leave a cross-fact rowset join unresolvable.
    v4_history = V4History(
        base_environment=history.base_environment,
        build_caches=history.build_caches,
    )
    # A presence probe in the HAVING must be materialized below the merge, on
    # its own member's side. The HAVING wrap sits above the merge, where the
    # member reads as the group's mandatory coalesce, so re-deriving the probe
    # inline there can never yield NULL. Demanding it as a hidden output pins it
    # to the member's own boundary and carries it through the join un-fused.
    # The WHERE path needs no such step: its condition args already enter the
    # concept graph.
    having_probes = having_presence_probes(build_statement, build_environment)
    info = search_concepts_v4(
        mandatory_list=list(build_statement.output_components) + having_probes,
        history=v4_history,
        environment=build_environment,
        depth=0,
        g=graph,
        conditions=[conditions] if conditions else [],
        staged_conditions=staged_conditions,
    )
    if info.strategy_node is None:
        _raise_unresolved(
            build_statement, build_environment, graph, conditions, info.unbuilt_reason
        )
    ds = _having_wrap(
        info.strategy_node, build_statement, build_environment, graph, v4_history
    )
    _finish_query_node(ds, build_statement)
    _raise_if_partial_outputs(ds, build_statement, graph)
    return ds


def get_query_node(
    environment: Environment,
    statement: SelectLineage | MultiSelectLineage,
    history: V4History | None = None,
    scoped_joins: list[tuple[str, str, JoinType]] | None = None,
    build_lineage_sink: (
        list[BuildSelectLineage | BuildMultiSelectLineage] | None
    ) = None,
) -> StrategyNode:
    if not statement.output_components:
        raise ValueError(f"Statement has no output components {statement}")
    history = history or V4History(
        base_environment=environment,
        build_caches=_session_build_caches(environment, scoped_joins),
    )
    logger.info(
        f"{LOGGER_PREFIX} building query node for {statement.output_components} grain {statement.grain}"
    )
    if isinstance(statement, SelectLineage):
        statement = scope_totals(statement, environment)
    caches = history.build_caches
    base_factory = _baseline_factory(environment, caches, scoped_joins)
    build_statement: BuildSelectLineage | BuildMultiSelectLineage = base_factory.build(
        statement
    )
    if build_lineage_sink is not None:
        build_lineage_sink.append(build_statement)

    # Baseline + overlay delta (see nested_select.build_nested_select): the
    # statement's own materialization seeds the per-resolution baseline that
    # nested arms under the same scoped joins then reuse.
    baseline = _shared_baseline(environment, caches, base_factory)
    build_environment = environment.materialize_delta(
        baseline,
        build_statement.local_concepts,
        pseudonym_map=base_factory.pseudonym_map,
        grain_build_cache=base_factory.grain_build_cache,
        canonical_build_cache=caches.canonical_build_cache,
        multi_select_build_cache=caches.multi_select_build_cache,
        datasource_build_cache=caches.datasource_build_cache,
        scoped_joins=caches.scoped_joins,
    )
    if isinstance(build_statement, BuildSelectLineage):
        build_environment.partial_sources = elect_partials(
            build_statement.output_components,
            build_environment.concepts,
            build_environment.datasources.values(),
        )
    carried = _carry_order_by_concepts(build_statement)
    graph = generate_scope_graph(
        build_environment, statement, environment, build_statement
    )

    staged_conditions = (
        build_statement.where_clauses or None
        if isinstance(build_statement, BuildSelectLineage)
        else None
    )

    with padding_scope(statement_pads(build_statement)):
        return _plan_query_node(
            build_statement=build_statement,
            build_environment=build_environment,
            graph=graph,
            conditions=build_statement.where_clause,
            history=history,
            carried=carried,
            staged_conditions=staged_conditions,
        )


def get_query_datasources(
    environment: Environment,
    statement: SelectStatement | MultiSelectStatement,
    hooks: list[BaseHook] | None = None,
    build_lineage_sink: (
        list[BuildSelectLineage | BuildMultiSelectLineage] | None
    ) = None,
) -> QueryDatasource:
    join_clauses = (
        statement.join_clauses if isinstance(statement, SelectStatement) else []
    )
    scoped_joins = [
        (j.source_address, j.target_address, j.join_type) for j in join_clauses
    ]
    sink: list[BuildSelectLineage | BuildMultiSelectLineage] = (
        build_lineage_sink if build_lineage_sink is not None else []
    )
    ds = get_query_node(
        environment,
        statement.as_lineage(environment),
        scoped_joins=scoped_joins,
        build_lineage_sink=sink,
    )
    with padding_scope(statement_pads(sink[-1]) if sink else pads_allowed()):
        final_qds = ds.resolve()
    if plan_trace.active():
        plan_trace.record(
            "root strategy node resolved",
            plan_trace.ResolveStep(
                node=plan_trace.strategy_node(ds),
                datasource=plan_trace.query_datasource(final_qds, ds),
            ),
        )

    if hooks:
        for hook in hooks:
            hook.process_root_strategy_node(ds)

    return final_qds
