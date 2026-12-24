"""Taking the plan trace's snapshots: a planner object copied into its
record, and ``jsonable`` for one recorded whole."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import is_dataclass, replace
from enum import Enum
from typing import TYPE_CHECKING, Any

from trilogy.core.processing.plan_trace import _ACTIVE, _sourced_in, off_clock
from trilogy.core.processing.plan_trace_records import (
    ColumnTrace,
    ConceptTrace,
    CteTombstone,
    CteTrace,
    DatasourceTrace,
    EdgeTrace,
    EnvironmentTrace,
    GraphTrace,
    JoinTrace,
    Json,
    KeyspaceTrace,
    NodeRef,
    NodeTrace,
    PaddingNullTrace,
    PlannedPairsTrace,
    QdsRef,
    QdsTrace,
    RegionTrace,
    SpanScopeTrace,
    TableRef,
    UnnestTrace,
)
from trilogy.core.processing.plan_trace_steps import DomainGraphStep, OptimizerStep
from trilogy.utility import field_values

if TYPE_CHECKING:
    from trilogy.core import graph as nx
    from trilogy.core.domain_graph import DomainGraph
    from trilogy.core.models.build.concept import BuildConcept
    from trilogy.core.models.build.conditions import BoolExpr
    from trilogy.core.models.build.datasource import BuildDatasource
    from trilogy.core.models.build.environment import BuildEnvironment, SpanScope
    from trilogy.core.models.execute.cte import CTE, UnionCTE
    from trilogy.core.models.execute.datasource import QueryDatasource
    from trilogy.core.models.execute.joins import Join
    from trilogy.core.models.execute.sources import InputProvider, InputRestriction
    from trilogy.core.models.keyspace import Keyspace
    from trilogy.core.processing.join_resolution import PlannedPairs
    from trilogy.core.processing.nodes import StrategyNode

    from .v4_helper.edges import EdgeMap


@off_clock
def optimizer_step(
    phase: str,
    rule: str,
    loops: int,
    before: dict[str, CteTrace],
    after: dict[str, CteTrace],
    merged: dict[str, str],
) -> OptimizerStep:
    changed = {
        name: diff
        for name in before.keys() & after.keys()
        if (diff := _field_diff(before[name], after[name]))
    }
    return OptimizerStep(
        phase=phase,
        rule=rule,
        loops=loops,
        added=[after[n] for n in sorted(after.keys() - before.keys())],
        removed=[
            CteTombstone(n, phase, rule, merged.get(n))
            for n in sorted(before.keys() - after.keys())
        ],
        changed=dict(sorted(changed.items())),
    )


def _field_diff(before: CteTrace, after: CteTrace) -> dict[str, list[Json]]:
    out = {}
    for (f, old_value), (_, new_value) in zip(
        field_values(before), field_values(after)
    ):
        old, new = jsonable(old_value), jsonable(new_value)
        if old != new:
            out[f.name] = [old, new]
    return out


@off_clock
def expression(e: Any) -> str | None:
    """An expression (or where clause) as the dialect renders it, with
    unqualified columns. None when no trace is recording, so eager call sites
    cost nothing. Rowsets, unions and subselects have no SQL outside their
    CTE; those keep their own spelling."""
    from trilogy.core.models.build.conditions import BuildWhereClause

    trace = _ACTIVE.get()
    if e is None or trace is None:
        return None
    if isinstance(e, BuildWhereClause):
        e = e.conditional
    try:
        return trace.renderer.render_expr(e)
    except (TypeError, KeyError, AssertionError):
        return str(e)


@off_clock
def jsonable(value: Any) -> Any:
    """A JSON value for any planner object: concepts by address, expressions
    as rendered, dataclasses by field, enums by value, sets sorted, and
    anything else by ``str``."""
    from trilogy.core.models.build.concept import BuildConcept, BuildConceptArgs

    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, dict):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (set, frozenset)):
        return sorted(jsonable(v) for v in value)
    if isinstance(value, (list, tuple)):
        return [jsonable(v) for v in value]
    if isinstance(value, BuildConcept):
        return value.address
    if isinstance(value, BuildConceptArgs):
        rendered = expression(value)
        return str(value) if rendered is None else rendered
    if is_dataclass(value) and not isinstance(value, type):
        return {f.name: jsonable(v) for f, v in field_values(value)}
    return str(value)


def addresses(concepts: list[BuildConcept] | tuple[BuildConcept, ...]) -> list[str]:
    return [c.address for c in concepts]


def _lineage(c: BuildConcept) -> str | None:
    from trilogy.core.models.build.functions import BuildAggregateWrapper

    rendered = expression(c.lineage)
    if isinstance(c.lineage, BuildAggregateWrapper) and c.lineage.by:
        return f"{rendered} by {', '.join(b.address for b in c.lineage.by)}"
    return rendered


@off_clock
def graph_concepts(env: BuildEnvironment, attrs: dict[str, Any]) -> list[ConceptTrace]:
    found = (env.concepts.get(a.address) for a in attrs.values())
    return [concept(c) for c in {c.address: c for c in found if c}.values()]


@off_clock
def concept(c: BuildConcept) -> ConceptTrace:
    return ConceptTrace(
        address=c.address,
        purpose=c.purpose.value,
        derivation=c.derivation.value,
        granularity=c.granularity.value,
        datatype=str(c.datatype),
        keys=sorted(c.keys or ()),
        grain=sorted(c.grain.components) if c.grain else [],
        lineage=_lineage(c),
        pseudonyms=sorted(c.pseudonyms),
        modifiers=[m.value for m in c.modifiers],
    )


@off_clock
def datasource(ds: BuildDatasource) -> DatasourceTrace:
    from trilogy.core.enums import Modifier

    return DatasourceTrace(
        name=ds.name,
        identifier=ds.identifier,
        address=str(ds.address),
        grain=sorted(ds.grain.components),
        where=expression(ds.where),
        non_partial_for=expression(ds.non_partial_for),
        columns=[
            ColumnTrace(
                alias=str(col.alias),
                concept=col.concept.address,
                partial=Modifier.PARTIAL in col.modifiers,
                nullable=Modifier.NULLABLE in col.modifiers,
                origin=col.origin_address,
            )
            for col in ds.columns
        ],
        column_level_partial=sorted(ds.column_level_partial_addresses),
    )


@off_clock
def environment(
    env: BuildEnvironment, datasources: Sequence[BuildDatasource]
) -> EnvironmentTrace:
    outputs, hidden = env.statement_output_addresses, env.statement_hidden_addresses
    return EnvironmentTrace(
        datasources=[datasource(ds) for ds in datasources],
        statement_outputs=sorted(outputs) if outputs is not None else None,
        statement_hidden=sorted(hidden) if hidden is not None else None,
        partial_sources=_partial_sources(env.partial_sources),
    )


def _partial_sources(sources: dict[str, BuildConcept]) -> dict[str, str]:
    return {k: v.address for k, v in sorted(sources.items())}


@off_clock
def span_scope(scope: SpanScope) -> SpanScopeTrace:
    return SpanScopeTrace(
        unextended=sorted(scope.unextended),
        totalled=sorted(scope.totalled),
        held=sorted(scope.held),
        reads=sorted(scope.reads),
    )


@off_clock
def keyspace(ks: Keyspace) -> KeyspaceTrace:
    regions = [
        RegionTrace(
            index=i,
            present=sorted(r.present),
            spans=sorted(r.spans),
            has_own_rows=r.has_own_rows,
            emptied_by=sorted(r.emptied_by),
            witnesses=sorted(r.witnesses),
            completions=[jsonable(c) for c in r.completions],
            reach=sorted(r.reach),
            own_reach=sorted(r.own_reach),
            filtered=r.filtered,
            witness_spans=sorted(r.witness_spans),
            describe=r.describe(),
        )
        for i, r in enumerate(ks.regions)
    ]
    # keyed by the environment's id as well, which means nothing in a trace
    padding = {
        (address, region.describe(), null)
        for (address, region, _), null in ks.padding_nulls.items()
    }
    matrix = {
        output: [
            (
                "defined"
                if ks.defined_on(output, r)
                else "carried" if ks.carried_on(output, r) else "absent"
            )
            for r in ks.regions
        ]
        for output in ks.outputs
    }
    return KeyspaceTrace(
        describe=ks.describe(),
        regions=regions,
        outputs=list(ks.outputs),
        keys_by_address={k: sorted(v) for k, v in sorted(ks.keys_by_address.items())},
        span_reach={k: sorted(v) for k, v in sorted(ks.span_reach.items())},
        witnessed=dict(sorted(ks.witnessed.items())),
        unread_spans=sorted(ks.unread_spans),
        value_null_spans=sorted(ks.value_null_spans),
        axis_arms=[sorted(arm) for arm in ks.axis_arms],
        padding_nulls=[PaddingNullTrace(*p) for p in sorted(padding)],
        output_demanded_spans=sorted(ks.output_demanded_spans),
        in_play_spans=sorted(ks.in_play_spans),
        families=[sorted(f) for f in ks.families],
        matrix=matrix,
    )


@off_clock
def graph(g: nx.DiGraph, edges: EdgeMap, attrs: dict[str, Any]) -> GraphTrace:
    """A topology graph with its side maps: nodes carry their attrs, edges
    their kind and phase."""
    edge_traces = []
    for u, v in g.edges:
        e = edges.get((u, v))
        edge_traces.append(
            EdgeTrace(u, v)
            if e is None
            else EdgeTrace(
                u,
                v,
                e.kind.value,
                e.phase.value if e.phase else None,
                e.alt_group,
            )
        )
    return GraphTrace(
        nodes={node: jsonable(attrs.get(node)) for node in g.nodes},
        edges=edge_traces,
    )


@off_clock
def strategy_node(node: StrategyNode | None) -> NodeTrace | None:
    """The node tree. A parent shared by two consumers is expanded once and
    referenced by id afterwards, so a diamond stays a diamond."""
    if node is None:
        return None
    out = _node(node, {})
    assert isinstance(out, NodeTrace)
    return out


def _pairs(pairs: Any, right: str) -> list[str]:
    return [
        f"{p.node.identifier}.{p.left.address} = {right}.{p.right.address}"
        for p in pairs or []
    ]


def _node_label(node: StrategyNode) -> str:
    group = f"<{node.origin_group}>" if node.origin_group else ""
    return f"{type(node).__name__}{group}"


def _node(node: StrategyNode, seen: dict[int, str]) -> NodeTrace | NodeRef:
    from trilogy.core.processing.nodes import MergeNode, SelectNode

    key = id(node)
    if key in seen:
        return NodeRef(seen[key], type(node).__name__)
    ident = f"n{len(seen)}"
    seen[key] = ident
    out = NodeTrace(
        id=ident,
        type=type(node).__name__,
        outputs=addresses(node.output_concepts),
        inputs=addresses(node.input_concepts),
        hidden=sorted(node.hidden_concepts),
        grain=sorted(node.grain.components) if node.grain else None,
        conditions=expression(node.conditions),
        preexisting_conditions=expression(node.preexisting_conditions),
        partial=addresses(node.partial_concepts),
        nullable=addresses(node.nullable_concepts),
        rollup=addresses(node.rollup_concepts),
        existence=addresses(node.existence_concepts),
        force_group=node.force_group,
        limit=node.limit,
        region_spans=sorted(node.region_spans),
        region_boundary=node.region_boundary,
        parents=[_node(p, seen) for p in node.parents],
        group=node.origin_group,
        sourced_in=_sourced_in(node),
        ordering=str(node.ordering) if node.ordering else None,
    )
    if isinstance(node, SelectNode) and node.datasource:
        return replace(out, datasource=node.datasource.identifier)
    if isinstance(node, MergeNode):
        labels = {id(p): _node_label(p) for p in node.parents}
        return replace(
            out,
            planned_pairs=_planned_pairs(node.planned_pairs, labels),
            lookups=sorted(labels[i] for i in node.lookups if i in labels),
            gates=sorted(labels[i] for i in node.gates if i in labels),
            host_stitch=node.host_stitch,
            preserve_parents=node.preserve_parents,
            whole_grain=node.whole_grain,
            force_join_type=(
                node.force_join_type.value if node.force_join_type else None
            ),
            span_scope=span_scope(node.span_scope),
            joins=[
                JoinTrace(
                    left=_node_label(j.left) if j.left is not None else "",
                    right=_node_label(j.right),
                    type=j.join_type.value,
                    concepts=addresses(j.concepts or []),
                    pairs=[
                        f"{p.left.address} = {p.right.address}" for p in j.pairs or []
                    ],
                    modifiers=[m.value for m in j.modifiers],
                )
                for j in node.node_joins or []
            ],
        )
    return out


def _planned_pairs(
    pairs: PlannedPairs | None, labels: dict[int, str]
) -> PlannedPairsTrace | None:
    if pairs is None:
        return None
    return PlannedPairsTrace(
        sides={labels.get(i, str(i)): sorted(g) for i, g in pairs.sides.items()},
        keys={" + ".join(sorted(g)): sorted(k) for g, k in pairs.keys.items()},
        grain_paired=sorted(pairs.grain_paired),
        order=list(pairs.order),
    )


@off_clock
def query_datasource(qds: QueryDatasource, root: StrategyNode) -> QdsTrace:
    """The resolved tree. Each strategy node caches the datasource it
    resolved to, so walking `root` ties every datasource (and the CTE later
    built from it) back to the group that built its node."""
    from trilogy.core.processing.nodes import StrategyNode as Node

    trace = _ACTIVE.get()
    assert trace is not None
    pending: list[Node] = [root]
    while pending:
        node = pending.pop()
        if node.resolution_cache is not None and node.origin_group:
            trace._qds_groups.setdefault(
                id(node.resolution_cache), (node.resolution_cache, node.origin_group)
            )
        pending.extend(node.parents)
    out = _qds(qds, {})
    assert isinstance(out, QdsTrace)
    return out


def _qds(source: Any, seen: dict[int, str]) -> QdsTrace | QdsRef | TableRef:
    from trilogy.core.models.build.datasource import BuildDatasource
    from trilogy.core.models.execute.joins import Join

    if isinstance(source, BuildDatasource):
        return TableRef(source.identifier)
    key = id(source)
    if key in seen:
        return QdsRef(seen[key], source.identifier)
    ident = f"q{len(seen)}"
    seen[key] = ident
    joins: list[JoinTrace | UnnestTrace] = [
        (
            JoinTrace(
                left=j.left.identifier if j.left else None,
                right=j.right.identifier,
                type=j.join_type.value,
                concepts=addresses(j.concepts or []),
                pairs=_pairs(j.pairs, j.right.identifier),
                modifiers=[m.value for m in j.modifiers],
            )
            if isinstance(j, Join)
            else UnnestTrace(addresses(j.concepts), j.alias)
        )
        for j in source.joins
    ]
    return QdsTrace(
        id=ident,
        identifier=source.identifier,
        source_type=source.source_type.value,
        grain=sorted(source.grain.components),
        outputs=addresses(source.output_concepts),
        hidden=sorted(source.hidden_concepts),
        condition=expression(source.condition),
        group_required=source.group_required,
        force_group=source.force_group,
        limit=source.limit,
        partial=addresses(source.partial_concepts),
        nullable=addresses(source.nullable_concepts),
        region_spans=sorted(source.region_spans),
        zero_filled=sorted(source.zero_filled),
        joins=joins,
        datasources=[_qds(d, seen) for d in source.datasources],
        inputs=addresses(source.input_concepts),
        set_operator=source.set_operator.value,
        rollup=addresses(source.rollup_concepts),
        join_derived=addresses(source.join_derived_concepts),
        existence_sources={
            k: sorted(s.identifier for s in v)
            for k, v in sorted(source.existence_source_map.items())
        },
        ordering=str(source.ordering) if source.ordering else None,
        base_datasource=(
            source.base_datasource.identifier if source.base_datasource else None
        ),
        region_zero_filled=sorted(source.region_zero_filled),
        distinct_counts=sorted(source.distinct_counts),
        at_grain_aggregates=sorted(source.at_grain_aggregates),
        partial_sources=_partial_sources(source.partial_sources),
        presence_marker=(
            source.presence_marker.address if source.presence_marker else None
        ),
        grouping_sets=jsonable(source.grouping_sets),
        group=_group_of(source),
    )


def _group_of(source: Any) -> str | None:
    trace = _ACTIVE.get()
    hit = trace._qds_groups.get(id(source)) if trace is not None else None
    return hit[1] if hit else None


def _cte_ref(consumer: CTE, join: Join, node: CTE | UnionCTE) -> str:
    """The alias the SQL uses, and the CTE behind it when they differ (an
    inlined datasource renders under its table alias)."""
    alias = consumer.alias_of(node)
    return alias if alias == node.name else f"{alias} ({node.name})"


def _cte_join_left(consumer: CTE, join: Join) -> str | None:
    """A join names its left side only when it has one; otherwise its key
    pairs do, one CTE per pair."""
    if join.left is not None:
        return _cte_ref(consumer, join, join.left)
    sides = sorted({_cte_ref(consumer, join, k.node) for k in join.pairs or []})
    return ", ".join(sides) or None


@off_clock
def _input_provider(provider: InputProvider | None) -> str | None:
    if provider is None:
        return None
    columns = ", ".join(f"{col} = {c.address}" for col, c in provider.columns)
    return (
        f"{provider.datasource.name}: {columns}{_where(provider.condition)}"
        f"{_input_restrictions(provider.restrictions)}"
    )


def _where(condition: BoolExpr | None) -> str:
    return f" where {expression(condition)}" if condition else ""


def _input_restrictions(restrictions: tuple[InputRestriction, ...]) -> str:
    return "".join(
        f" [in {r.datasource.name} on {', '.join(k.address for _, k in r.keys)}"
        f"{_where(r.condition)}{_input_restrictions(r.restrictions)}]"
        for r in restrictions
    )


def cte(c: CTE | UnionCTE) -> CteTrace:
    from trilogy.core.models.execute.cte import CTE
    from trilogy.core.models.execute.joins import Join

    out = CteTrace(
        name=c.name,
        kind=type(c).__name__,
        outputs=addresses(c.output_columns),
        hidden=sorted(c.hidden_concepts),
        grain=sorted(c.grain.components),
        parents=[p.name for p in c.parent_ctes],
        partial=addresses(c.partial_concepts),
        rollup=addresses(c.rollup_concepts),
        limit=c.limit,
        order_by=str(c.order_by) if c.order_by else None,
        group=_group_of(c.source),
        existence_sources={
            k: sorted(v) for k, v in sorted(c.existence_source_map.items())
        },
    )
    if not isinstance(c, CTE):
        return replace(
            out, operator=c.operator, internal=[i.name for i in c.internal_ctes]
        )
    return replace(
        out,
        group_to_grain=c.group_to_grain,
        condition=expression(c.condition),
        semi_join_filters=[
            f"{f.feeder}: " + ", ".join(f"{p.address} = {m.address}" for p, m in f.keys)
            for f in c.semi_join_filters
        ],
        nullable=addresses(c.nullable_concepts),
        join_derived=addresses(c.join_derived_concepts),
        region_zero_filled=sorted(c.region_zero_filled),
        zero_filled=sorted(c.zero_filled),
        distinct_counts=sorted(c.distinct_counts),
        at_grain_aggregates=sorted(c.at_grain_aggregates),
        padding=[
            name
            for name, on in (
                ("pad_rows", c.pad_rows),
                ("pad_total", c.pad_total),
                ("total_over_kept", c.total_over_kept),
                ("keeps_empty_total", c.keeps_empty_total),
                ("total_of_constants", c.total_of_constants),
                ("where_filters_total", c.where_filters_total),
                ("completed_atoms", bool(c.completed_atoms)),
                ("padded_values", bool(c.padded_values)),
                ("padded_row", bool(c.padded_row)),
                ("padded_scalars", bool(c.padded_scalars)),
                ("row_marks", c.row_marks),
                ("marks_base", c.marks_base),
                ("marks_rows", c.marks_rows),
                ("marks_result", c.marks_result),
            )
            if on
        ],
        partial_sources=_partial_sources(c.partial_sources),
        grouping_sets=jsonable(c.grouping_sets),
        collapsed_filters=(
            None if c.collapsed_filters is None else sorted(c.collapsed_filters)
        ),
        inlined=[p.name for p in c.inlined_parents],
        base_name=str(c.base_name_override) if c.base_name_override else None,
        base_alias=c.base_alias_override,
        input_provider=_input_provider(c.input_provider),
        base=c.base_alias,
        joins=[
            (
                JoinTrace(
                    left=_cte_join_left(c, j),
                    right=_cte_ref(c, j, j.right),
                    type=j.join_type.value,
                    pairs=[
                        f"{c.alias_of(k.node)}.{k.left.address}"
                        f" = {c.alias_of(j.right)}.{k.right.address}"
                        for k in j.pairs or []
                    ],
                    condition=expression(j.condition),
                    modifiers=[m.value for m in j.modifiers],
                )
                if isinstance(j, Join)
                else UnnestTrace(str(j.object_to_unnest), j.alias)
            )
            for j in c.joins
        ],
    )


@off_clock
def domain_graph(graph: DomainGraph, merge_map: dict[str, str]) -> DomainGraphStep:
    return DomainGraphStep(
        edges=[jsonable(e) for e in graph.edges],
        fds=[jsonable(f) for f in graph.fd_edges],
        canonical_map=dict(sorted(graph.canonical_map().items())),
        merge_map=dict(sorted(merge_map.items())),
    )
