from typing import NamedTuple

from trilogy.constants import DEFAULT_NAMESPACE, logger
from trilogy.core.address_inputs import attach_input_providers
from trilogy.core.constants import ROLLUP_NAMESPACE_PREFIX
from trilogy.core.domain_edges import tag_scoped_joins
from trilogy.core.domain_graph import DomainGraph
from trilogy.core.domain_minting import assemble_full_graph
from trilogy.core.enums import FunctionType, JoinType
from trilogy.core.models.author.concept import ConceptRef, compute_safe_address
from trilogy.core.models.author.functions import Function
from trilogy.core.models.author.lineage import (
    RollupSelectLineage,
    RowsetItem,
    SelectLineage,
)
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildSelectLineage,
)
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.execute.cte import CTE, DatasourceCTE, UnionCTE
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.optimization import optimize_ctes
from trilogy.core.padding import mark_padding
from trilogy.core.processing import plan_trace
from trilogy.core.query_ctes import datasource_to_cte
from trilogy.core.query_node import LOGGER_PREFIX, get_query_datasources
from trilogy.core.scope_diagnostics.extract import extract_derived_value_scopes
from trilogy.core.scope_diagnostics.scopes import DerivedValueScope
from trilogy.core.scope_diagnostics.value_warnings import (
    scoped_join_unused_side_warnings,
)
from trilogy.core.statements.author import (
    CallStatement,
    ChartLayer,
    ChartStatement,
    CopyStatement,
    MultiSelectStatement,
    SelectJoin,
    SelectStatement,
)
from trilogy.core.statements.execute import (
    ProcessedCallStatement,
    ProcessedChartCopyStatement,
    ProcessedChartLayer,
    ProcessedChartStatement,
    ProcessedCopyStatement,
    ProcessedQuery,
)
from trilogy.core.table_folds import unfold_tables
from trilogy.hooks.base_hook import BaseHook
from trilogy.utility import gc_paused, unique


def _extract_params(*concept_dicts) -> dict:
    result = {}
    for concepts in concept_dicts:
        for concept in concepts.values():
            if (
                isinstance(concept.lineage, Function)
                and concept.lineage.operator == FunctionType.CONSTANT
            ):
                result[concept.safe_address] = concept.lineage.arguments[0]
    return result


def flatten_ctes(input: CTE | UnionCTE) -> list[CTE | UnionCTE]:
    output = [input]
    for cte in input.parent_ctes:
        output += flatten_ctes(cte)
    return output


def process_copy(
    environment: Environment,
    statement: CopyStatement,
    hooks: list[BaseHook] | None = None,
) -> ProcessedCopyStatement | ProcessedChartCopyStatement:
    if isinstance(statement.select, ChartStatement):
        chart = process_chart(
            environment=environment, statement=statement.select, hooks=hooks
        )
        return ProcessedChartCopyStatement(
            target=statement.target,
            target_type=statement.target_type,
            options=dict(statement.options),
            chart=chart,
        )
    select = process_query(
        environment=environment, statement=statement.select, hooks=hooks
    )

    arg_dict = {k: v for k, v in select.__dict__.items()}
    return ProcessedCopyStatement(
        **arg_dict,
        target=statement.target,
        target_type=statement.target_type,
        options=dict(statement.options),
    )


def process_call(
    environment: Environment,
    statement: CallStatement,
    hooks: list[BaseHook] | None = None,
) -> ProcessedCallStatement:
    if statement.select is None:
        return ProcessedCallStatement(target=statement.target)
    query = process_query(
        environment=environment, statement=statement.select, hooks=hooks
    )
    return ProcessedCallStatement(target=statement.target, query=query)


def _binding_safe_address(
    binding, environment: Environment, output_fields: set[str]
) -> str:
    """The select-output field a binding names.

    An `as` alias resolves to a projected output of that name when one exists;
    otherwise it is a display label only and the bound concept itself is the
    field. Computed expressions have no address, so they require a projected
    alias."""
    if binding.alias is not None:
        namespace = environment.namespace or DEFAULT_NAMESPACE
        alias_safe = compute_safe_address(namespace, binding.alias)
        if alias_safe in output_fields:
            return alias_safe
    if isinstance(binding.expr, ConceptRef):
        return binding.expr.safe_address
    if binding.alias is None:
        raise ValueError(
            f"Chart binding for role '{binding.role}' has a computed expression"
            " without an alias"
        )
    raise ValueError(
        f"Chart role '{binding.role}' aliases '{binding.alias}' but no select"
        f" output has that name: {output_fields}"
    )


def _process_chart_layer(
    environment: Environment,
    layer: ChartLayer,
    hooks: list[BaseHook] | None,
) -> ProcessedChartLayer:
    if layer.select is None:
        raise ValueError("Chart layer is missing a resolved select statement")
    select = process_query(environment=environment, statement=layer.select, hooks=hooks)
    output_fields = {c.safe_address for c in layer.select.output_components}

    role_map: dict[str, str] = {}
    field_labels: dict[str, str] = {}
    field_titles: dict[str, str] = {}
    for binding in layer.bindings:
        safe = _binding_safe_address(binding, environment, output_fields)
        if safe not in output_fields:
            raise ValueError(
                f"Chart role '{binding.role}' resolves to '{safe}' which is"
                f" not in select output: {output_fields}"
            )
        role_map[binding.role] = safe
        if binding.alias is not None:
            field_labels[safe] = binding.alias
        if binding.title is not None:
            field_titles[safe] = binding.title

    x_field = role_map.get("x_axis")
    y_field = role_map.get("y_axis")
    return ProcessedChartLayer(
        layer_type=layer.layer_type,
        query=select,
        field_labels=field_labels,
        field_titles=field_titles,
        x_fields=[x_field] if x_field else [],
        y_fields=[y_field] if y_field else [],
        color_field=role_map.get("color"),
        size_field=role_map.get("size"),
        group_field=role_map.get("group"),
        x_trellis_field=role_map.get("x_trellis"),
        y_trellis_field=role_map.get("y_trellis"),
        geo_field=role_map.get("geo"),
        annotation_field=role_map.get("annotation"),
    )


def process_chart(
    environment: Environment,
    statement: ChartStatement,
    hooks: list[BaseHook] | None = None,
) -> ProcessedChartStatement:
    layers = [
        _process_chart_layer(environment, layer, hooks) for layer in statement.layers
    ]
    return ProcessedChartStatement(
        layers=layers,
        placements=list(statement.placements),
        hide_legend=statement.hide_legend,
        show_title=statement.show_title,
        scale_x=statement.scale_x,
        scale_y=statement.scale_y,
    )


def _collect_rowset_scoped_joins(
    environment: Environment,
    statement: SelectStatement | MultiSelectStatement,
) -> list[tuple[str, str, JoinType]]:
    """Scoped joins authored inside rowset bodies (`with rs as left join ...`).

    They ride the rowset's select lineage, not the outer statement's
    ``join_clauses``, but their declarations must still reach the CTE-level
    narrowing registries."""
    out: list[tuple[str, str, JoinType]] = []
    seen_rowsets: set[str] = set()
    own = {ref.address for ref in statement.output_components}
    pools: list[dict] = [dict(environment.concepts.items())]
    if statement.local_concepts:
        pools.append(dict(statement.local_concepts))
    for pool in pools:
        for concept in pool.values():
            lineage = concept.lineage
            if not isinstance(lineage, RowsetItem):
                continue
            if lineage.rowset.name in seen_rowsets:
                continue
            seen_rowsets.add(lineage.rowset.name)
            # another statement's rollup relation: its joins were that
            # statement's own
            if (
                lineage.rowset.name.startswith(ROLLUP_NAMESPACE_PREFIX)
                and concept.address not in own
            ):
                continue
            select = lineage.rowset.select
            # a rollup TVF's joins are its arm's
            bodies = (
                select.selects if isinstance(select, RollupSelectLineage) else [select]
            )
            for body in bodies:
                if isinstance(body, SelectLineage):
                    out.extend(body.scoped_joins)
    return out


def _source_identifiers(
    source: BuildDatasource | QueryDatasource, out: set[str]
) -> None:
    if isinstance(source, QueryDatasource):
        for child in source.datasources:
            _source_identifiers(child, out)
    else:
        out.add(source.identifier)


def _plan_datasource_identifiers(ctes: list[CTE | UnionCTE]) -> set[str]:
    """Identifiers of every datasource the finished plan reads from,
    including scans the optimizer folded into their consumer."""
    out: set[str] = set()
    stack: list[CTE | UnionCTE] = list(ctes)
    while stack:
        node = stack.pop()
        if isinstance(node, UnionCTE):
            stack.extend(node.internal_ctes)
            continue
        stack.extend(node.inlined_parents)
        if isinstance(node, DatasourceCTE):
            out.add(node.datasource.identifier)
        _source_identifiers(node.source, out)
    return out


def process_query(
    environment: Environment,
    statement: SelectStatement | MultiSelectStatement,
    hooks: list[BaseHook] | None = None,
    having_alias: bool = False,
    supports_full_join: bool = True,
) -> ProcessedQuery:
    # `TRILOGY_PLAN_TRACE=<file>`: every top-level statement writes its own
    # plan trace there (a recorder already running, the debugger script's,
    # owns the file instead).
    trace_path = plan_trace.env_output_path()
    if trace_path is None or plan_trace.active():
        with gc_paused():
            return _process_query(
                environment, statement, hooks, having_alias, supports_full_join
            )
    plan_trace.start(str(statement))
    try:
        with gc_paused():
            return _process_query(
                environment, statement, hooks, having_alias, supports_full_join
            )
    finally:
        trace = plan_trace.stop()
        if trace is not None:
            trace.write(plan_trace.next_env_output_path(trace_path))


def _deduped_ctes(root_cte: CTE | UnionCTE) -> list[CTE | UnionCTE]:
    raw_ctes: list[CTE | UnionCTE] = list(reversed(flatten_ctes(root_cte)))
    seen: dict[str, CTE | UnionCTE] = {}
    # we can have duplicate CTEs at this point
    # so merge them together
    for cte in raw_ctes:
        held = seen.get(cte.name)
        if held is None:
            seen[cte.name] = cte
        elif held is not cte:
            # merge them up; every parent is in raw_ctes, so merged here too
            seen[cte.name] = (
                held.merge(cte, merge_parents=False)
                if isinstance(held, CTE)
                else held + cte
            )
    for cte in raw_ctes:
        cte.parent_ctes = unique([seen[x.name] for x in cte.parent_ctes], "name")
    deduped_ctes: list[CTE | UnionCTE] = list(seen.values())
    if plan_trace.active():
        plan_trace.record(
            "CTEs before optimization",
            plan_trace.CtesStep(
                root=root_cte.name, ctes=[plan_trace.cte(c) for c in deduped_ctes]
            ),
        )
    return deduped_ctes


def _statement_domain_graph(
    environment: Environment,
    statement: SelectStatement | MultiSelectStatement,
    join_clauses: list[SelectJoin],
) -> DomainGraph:
    """Every scoped join is a domain declaration; collect them scope-tagged, in
    declaration-priority order (statement, then global merges, then
    rowset-body joins, which ride the rowset's select lineage rather than the
    outer statement's join_clauses). The resulting graph
    (docs/domain_graph_design.md) feeds CTE-level join narrowing: the subset
    side of every subset relation drives directional narrowing, and
    EQUAL/INCOMPARABLE endpoints veto the outer-join upgrade (an EQUAL key
    may still narrow to INNER once completeness tests pass; a query-scoped
    FULL/UNION key never does)."""
    scoped_pairs = tag_scoped_joins(
        statement=[
            (j.source_address, j.target_address, j.join_type) for j in join_clauses
        ],
        merges=environment.merges,
        rowset=_collect_rowset_scoped_joins(environment, statement),
    )
    # The optimizer needs the full graph: structural subset edges (rowset/filter
    # lineage) and binding facts drive proof-based narrowing, not just the
    # declared overlay. Registry shims filter on declared provenance, so the
    # canonical map and veto sets are unchanged by the extra edges.
    return assemble_full_graph(environment, DomainGraph.from_scoped_joins(scoped_pairs))


class _LabeledOutputs(NamedTuple):
    scoped_merge_map: dict[str, str]
    output_columns: list[ConceptRef]
    hidden_columns: set[str]


def _labeled_outputs(
    statement: SelectStatement | MultiSelectStatement, domain_graph: DomainGraph
) -> _LabeledOutputs:
    scoped_merge_map = dict(domain_graph.canonical_map())
    output_columns = statement.output_components
    hidden_columns = set(statement.hidden_components)
    if isinstance(statement, SelectStatement):
        labels = statement.labels
        scoped_merge_map.update(
            {shown.address: handle for handle, shown in labels.items()}
        )
        output_columns = [labels.get(c.address, c) for c in output_columns]
        hidden_columns = {
            labels[x].address if x in labels else x for x in hidden_columns
        }
    if plan_trace.active():
        plan_trace.record(
            "domain graph", plan_trace.domain_graph(domain_graph, scoped_merge_map)
        )
    return _LabeledOutputs(scoped_merge_map, output_columns, hidden_columns)


def _optimized_ctes(
    deduped_ctes: list[CTE | UnionCTE],
    root_cte: CTE | UnionCTE,
    statement: SelectStatement | MultiSelectStatement,
    having_alias: bool,
    domain_graph: DomainGraph,
    supports_full_join: bool,
) -> list[CTE | UnionCTE]:
    final_ctes = optimize_ctes(
        deduped_ctes,
        root_cte,
        statement,
        having_alias=having_alias,
        domain_graph=domain_graph,
        supports_full_join=supports_full_join,
    )
    attach_input_providers(final_ctes)
    if plan_trace.active():
        plan_trace.record(
            "CTEs after optimization",
            plan_trace.CtesStep(
                root=root_cte.name,
                ctes=[plan_trace.cte(c) for c in final_ctes],
                removed=plan_trace.removed_ctes(),
            ),
        )
    return final_ctes


def _derived_value_scopes(
    build_lineage_sink: list[BuildSelectLineage | BuildMultiSelectLineage],
    environment: Environment,
    join_clauses: list[SelectJoin],
) -> list[DerivedValueScope]:
    """Observational only: a diagnostics failure must never block the query."""
    if not build_lineage_sink:
        return []
    try:
        return extract_derived_value_scopes(
            build_lineage_sink[0], environment, join_clauses
        )
    except Exception as exc:
        logger.debug(f"{LOGGER_PREFIX} scope diagnostics extraction failed: {exc}")
        return []


def _plan_warnings(
    environment: Environment,
    join_clauses: list[SelectJoin],
    final_ctes: list[CTE | UnionCTE],
) -> list[dict]:
    if not join_clauses:
        return []
    try:
        return scoped_join_unused_side_warnings(
            environment, join_clauses, _plan_datasource_identifiers(final_ctes)
        )
    except Exception as exc:
        logger.debug(f"{LOGGER_PREFIX} scoped join diagnostics failed: {exc}")
        return []


def _process_query(
    environment: Environment,
    statement: SelectStatement | MultiSelectStatement,
    hooks: list[BaseHook] | None,
    having_alias: bool,
    supports_full_join: bool,
) -> ProcessedQuery:
    hooks = hooks or []
    build_lineage_sink: list[BuildSelectLineage | BuildMultiSelectLineage] = []
    root_datasource = get_query_datasources(
        environment=environment,
        statement=statement,
        hooks=hooks,
        build_lineage_sink=build_lineage_sink,
    )
    for hook in hooks:
        hook.process_root_datasource(root_datasource)
    # this should always return 1 - TODO, refactor
    root_cte = datasource_to_cte(root_datasource, environment.cte_name_map)

    for hook in hooks:
        hook.process_root_cte(root_cte)
    deduped_ctes = _deduped_ctes(root_cte)
    root_cte.limit = statement.limit

    join_clauses = (
        statement.join_clauses if isinstance(statement, SelectStatement) else []
    )
    domain_graph = _statement_domain_graph(environment, statement, join_clauses)
    labeled = _labeled_outputs(statement, domain_graph)
    final_ctes = _optimized_ctes(
        deduped_ctes,
        root_cte,
        statement,
        having_alias,
        domain_graph,
        supports_full_join,
    )
    if final_ctes and build_lineage_sink:
        authored = {c.address for c in statement.output_components} - set(
            statement.hidden_components
        )
        folds = unfold_tables(final_ctes)
        mark_padding(final_ctes, build_lineage_sink[-1], environment, authored)
        folds.refold(final_ctes)
    derived_value_scopes = _derived_value_scopes(
        build_lineage_sink, environment, join_clauses
    )
    plan_warnings = _plan_warnings(environment, join_clauses, final_ctes)
    return ProcessedQuery(
        order_by=root_cte.order_by,
        limit=statement.limit,
        output_columns=labeled.output_columns,
        ctes=final_ctes,
        base=root_cte,
        hidden_columns=labeled.hidden_columns,
        local_concepts=statement.local_concepts,
        locally_derived=statement.locally_derived,
        parameters=_extract_params(environment.concepts, statement.local_concepts),
        scoped_merge_map=labeled.scoped_merge_map,
        derived_value_scopes=derived_value_scopes,
        plan_warnings=plan_warnings,
    )
