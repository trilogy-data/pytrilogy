import weakref
from collections import OrderedDict, defaultdict
from collections.abc import Sequence
from dataclasses import replace
from functools import partial
from math import ceil
from threading import RLock
from typing import Any, NamedTuple, NoReturn

from trilogy.constants import CONFIG, DEFAULT_NAMESPACE, logger
from trilogy.core.address_inputs import attach_input_providers
from trilogy.core.constants import CONSTANT_DATASET, ROLLUP_NAMESPACE_PREFIX
from trilogy.core.domain_graph import DomainGraph, assemble_full_graph, tag_scoped_joins
from trilogy.core.enums import (
    NEVER_NULL_FUNCTIONS,
    BooleanOperator,
    DatasourceState,
    Derivation,
    FunctionClass,
    FunctionType,
    JoinType,
    Modifier,
    SourceType,
)
from trilogy.core.ergonomics import generate_cte_names
from trilogy.core.exceptions import (
    DisconnectedConceptsException,
    InvalidSyntaxException,
    UnresolvableQueryException,
)
from trilogy.core.graph_models import ReferenceGraph
from trilogy.core.models.author import (
    ConceptRef,
    Conditional,
    Function,
    MultiSelectLineage,
    RollupSelectLineage,
    RowsetItem,
    SelectLineage,
    WhereClause,
    combine_staged_wheres,
    compute_safe_address,
    prepend_where_stage,
)
from trilogy.core.models.build import (
    BuildAggregateWrapper,
    BuildBetween,
    BuildCaseElse,
    BuildCaseSimpleWhen,
    BuildCaseWhen,
    BuildComparison,
    BuildConcept,
    BuildConceptArgs,
    BuildConditional,
    BuildDatasource,
    BuildFunction,
    BuildGrain,
    BuildHavingClause,
    BuildMultiSelectLineage,
    BuildOrderBy,
    BuildOrderItem,
    BuildParenthetical,
    BuildRowsetItem,
    BuildSelectLineage,
    BuildSubselectComparison,
    BuildWhereClause,
    Factory,
    rebase_locals,
)
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.models.core import DataType, arg_to_datatype
from trilogy.core.models.datasource import Address, Datasource
from trilogy.core.models.environment import Environment
from trilogy.core.models.execute import (
    CTE,
    CTEJoin,
    DatasourceCTE,
    Join,
    QueryDatasource,
    RecursiveCTE,
    SourceJoin,
    UnionCTE,
    UnnestJoin,
    coalesce_duplicate_joins,
)
from trilogy.core.models.reference_index import dependents
from trilogy.core.optimization import optimize_ctes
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
from trilogy.core.processing.nodes import (
    BuildCaches,
    SelectNode,
    StrategyNode,
)
from trilogy.core.processing.statement_scope import generate_scope_graph
from trilogy.core.processing.utility import unrenderable_outputs
from trilogy.core.processing.v4_helper.staged_where import CROSS_ROW_DERIVATIONS
from trilogy.core.scope_diagnostics import (
    DerivedValueScope,
    extract_derived_value_scopes,
    scoped_join_unused_side_warnings,
)
from trilogy.core.statements.author import (
    CallStatement,
    ChartLayer,
    ChartStatement,
    CopyStatement,
    MultiSelectStatement,
    PersistStatement,
    SelectJoin,
    SelectStatement,
)
from trilogy.core.statements.execute import (
    MaterializedDataset,
    ProcessedCallStatement,
    ProcessedChartCopyStatement,
    ProcessedChartLayer,
    ProcessedChartStatement,
    ProcessedCopyStatement,
    ProcessedQuery,
    ProcessedQueryPersist,
)
from trilogy.hooks.base_hook import BaseHook
from trilogy.utility import assume_unique, gc_paused, unique

LOGGER_PREFIX = "[QUERY BUILD]"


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


def base_join_to_join(
    base_join: SourceJoin | UnnestJoin, ctes: list[CTE | UnionCTE]
) -> CTEJoin | UnnestJoin:
    """Bind a datasource-level join onto the CTEs built for its datasources."""
    if isinstance(base_join, UnnestJoin):
        return base_join
    return base_join.bound_keys().bind(partial(_datasource_cte, ctes))


def _datasource_cte(
    ctes: list[CTE | UnionCTE], datasource: BuildDatasource | QueryDatasource
) -> CTE | UnionCTE:
    """The CTE built for `datasource`, or for a source based on it."""
    eligible = set()
    for cte in ctes:
        if cte.source.identifier == datasource.identifier:
            return cte
        eligible.add(cte.source.identifier)
    for cte in ctes:
        base = cte.source.base_datasource
        if base is not None:
            if base.identifier == datasource.identifier:
                return cte
            eligible.add(base.identifier)
    raise ValueError(
        f"Could not find CTE for datasource {datasource.identifier}; have {eligible}"
    )


def _pseudonym_closure(address: str, ctes: list[CTE | UnionCTE]) -> set[str]:
    """Addresses transitively pseudonym-equivalent to ``address`` across the
    child CTEs' output columns. Pseudonym sets on chained merged keys
    (`a=b=c`) are pairwise, not closed (a-b and b-c without a-c), so a
    one-hop test misses the far member."""
    edges: dict[str, set[str]] = defaultdict(set)
    for cte in ctes:
        for column in cte.output_columns:
            for pseudonym in column.pseudonyms:
                edges[column.address].add(pseudonym)
                edges[pseudonym].add(column.address)
    closure = {address}
    stack = [address]
    while stack:
        for neighbor in edges.get(stack.pop(), ()):
            if neighbor not in closure:
                closure.add(neighbor)
                stack.append(neighbor)
    return closure


def generate_source_map(
    query_datasource: QueryDatasource, all_new_ctes: list[CTE | UnionCTE]
) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    source_map: dict[str, list[str]] = defaultdict(list)
    # now populate anything derived in this level
    for qdk, qdv in query_datasource.source_map.items():
        unnest = [x for x in qdv if isinstance(x, UnnestJoin)]
        for _ in unnest:
            source_map[qdk] = []
        basic = sorted(
            (x for x in qdv if isinstance(x, BuildDatasource)),
            key=lambda x: x.safe_identifier,
        )
        for base in basic:
            source_map[qdk].append(base.safe_identifier)

        ctes = [x for x in qdv if isinstance(x, QueryDatasource)]
        if ctes:
            names = {x.safe_identifier for x in ctes}
            matches = [
                cte for cte in all_new_ctes if cte.source.safe_identifier in names
            ]
            if not matches and names:
                raise SyntaxError(
                    f"Missing parent CTEs for source map; expecting {names}, have {[cte.source.safe_identifier for cte in all_new_ctes]}"
                )
            # when multiple sources exist (full join key), include partials
            multi_source = len(qdv) > 1
            closure = _pseudonym_closure(qdk, matches) if multi_source else {qdk}
            for cte in matches:
                outputs = {x.address for x in cte.output_columns}
                full = qdk in outputs and (
                    multi_source or qdk not in {z.address for z in cte.partial_concepts}
                )
                # A derived-key FULL join sources the canonical key from a side
                # that outputs it under a pseudonym column; accept that side so
                # the renderer coalesces both physical columns.
                pseudonym = multi_source and not closure.isdisjoint(outputs - {qdk})
                if full or pseudonym:
                    source_map[qdk].append(cte.safe_identifier)
            # otherwise accept a partial source
            if qdk not in source_map:
                source_map[qdk] = [matches[0].safe_identifier]
        if qdk not in source_map:
            if not qdv:
                source_map[qdk] = []
            elif CONFIG.validate_missing:
                raise ValueError(
                    f"Missing {qdk} in {source_map}, source map {query_datasource.source_map} "
                )

    # existence lookups use a separate map
    # as they cannot be referenced in row resolution
    existence_source_map: dict[str, list[str]] = defaultdict(list)
    for ek, ev in query_datasource.existence_source_map.items():
        ids = {x.safe_identifier for x in ev}
        ematches = [
            cte.name for cte in all_new_ctes if cte.source.safe_identifier in ids
        ]
        existence_source_map[ek] = ematches
    # Order-preserving dedup: the list order is the renderer's provider
    # preference (base alias, used_map), so it must not follow the hash seed.
    return {
        k: list(dict.fromkeys(v)) for k, v in source_map.items()
    }, existence_source_map


def datasource_to_query_datasource(datasource: BuildDatasource) -> QueryDatasource:
    sub_select: dict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]] = {
        **{c.address: {datasource} for c in datasource.concepts},
    }
    concepts = [c for c in datasource.concepts]
    concepts = unique(concepts, "address")
    return QueryDatasource(
        output_concepts=concepts,
        input_concepts=concepts,
        source_map=sub_select,
        grain=datasource.grain,
        datasources=[datasource],
        joins=[],
        partial_concepts=[x.concept for x in datasource.columns if not x.is_complete],
        rollup_concepts=[],
        base_datasource=datasource,
    )


def _mirrored_joins(joins: list[Join | UnnestJoin]) -> bool:
    """Two joins each bringing in a side the other pairs off."""
    edges = {
        (p.node.name, j.right.name)
        for j in joins
        if isinstance(j, Join)
        for p in j.pairs or []
    }
    return any((right, left) in edges for left, right in edges)


def generate_cte_name(full_name: str, name_map: dict[str, str]) -> str:
    cte_names = generate_cte_names()
    if CONFIG.human_identifiers:
        if full_name in name_map:
            return name_map[full_name]
        suffix = ""
        idx = len(name_map)
        if idx >= len(cte_names):
            int = ceil(idx / len(cte_names))
            suffix = f"_{int}"
        used = set(name_map.values())
        lookup = next(x for x in cte_names if x + suffix not in used)
        new_name = f"{lookup}{suffix}"
        name_map[full_name] = new_name
        return new_name
    else:
        return full_name.replace("<", "").replace(">", "").replace(",", "_")


def resolve_cte_base_name_and_alias_v2(
    name: str,
    source: QueryDatasource,
    source_map: dict[str, list[str]],
    raw_joins: list[Join | UnnestJoin],
) -> tuple[Address | str | None, str | None]:
    if not source.datasources:
        return None, None
    base = source.base_datasource
    if isinstance(base, BuildDatasource) and base.name != CONSTANT_DATASET:
        return base.address, base.safe_identifier

    joins: list[Join] = [join for join in raw_joins if isinstance(join, Join)]
    if joins:
        candidates = [x.left.name for x in joins if x.left]
        for join in joins:
            if join.pairs:
                candidates += [x.node.name for x in join.pairs if x.node]
        disallowed = [x.right.name for x in joins]
        cte = next((y for y in candidates if y not in disallowed), None)
        if cte is None:
            raise SyntaxError(
                f"Invalid join configuration {candidates} {disallowed} for {name}",
            )
        return cte, cte
    counts: dict[str, int] = defaultdict(lambda: 0)
    output_addresses = [x.address for x in source.output_concepts]
    input_address = [x.address for x in source.input_concepts]
    for k, v in source_map.items():
        for vx in v:
            if k in output_addresses:
                counts[vx] = counts[vx] + 1

            if k in input_address:
                counts[vx] = counts[vx] + 1
    if counts:
        return max(counts, key=counts.get), max(counts, key=counts.get)  # type: ignore
    return None, None


def _referenced_parents(
    parents: list[CTE | UnionCTE],
    base: BuildDatasource | QueryDatasource | None,
    source_map: dict[str, list[str]],
    existence_map: dict[str, list[str]],
    joins: list[Join | UnnestJoin],
) -> list[CTE | UnionCTE]:
    """A raw base datasource renders inline in FROM, so the sub-CTE minted
    for it is read only through a join or a source-map entry; one nothing
    names (an existence-only filter over a query-backed table, which
    inlining leaves alone) would be emitted dead."""
    if not isinstance(base, BuildDatasource):
        return parents
    named = {name for names in source_map.values() for name in names}
    named.update(name for names in existence_map.values() for name in names)
    for join in joins:
        if isinstance(join, Join):
            named.update(c.name for c in join.participants())
    return [
        parent
        for parent in parents
        if parent.name in named
        or not (
            isinstance(parent, DatasourceCTE)
            and parent.datasource.identifier == base.identifier
        )
    ]


def datasource_to_cte(
    query_datasource: QueryDatasource,
    name_map: dict[str, str],
    built: dict[int, CTE | UnionCTE] | None = None,
) -> CTE | UnionCTE:
    """`built` holds the CTE of each source of this plan already converted,
    by object: a source several consumers read is one CTE, where converting
    it per consumer made copies for the caller to merge back."""
    built = {} if built is None else built
    held = built.get(id(query_datasource))
    if held is None:
        held = _datasource_to_cte(query_datasource, name_map, built)
        built[id(query_datasource)] = held
    return held


def _union_to_cte(
    query_datasource: QueryDatasource,
    name_map: dict[str, str],
    built: dict[int, CTE | UnionCTE],
) -> UnionCTE:
    parents: list[CTE | UnionCTE] = []
    direct_parents: list[CTE | UnionCTE] = []
    for child in query_datasource.datasources:
        assert isinstance(child, QueryDatasource)
        child_cte = datasource_to_cte(child, name_map, built)
        direct_parents.append(child_cte)
        parents += child_cte.parent_ctes
    human_id = generate_cte_name(query_datasource.identifier, name_map)
    return UnionCTE(
        name=human_id,
        source=query_datasource,
        # same-name copies stay until `_process_query`'s dedupe merges them
        parent_ctes=assume_unique(parents),
        internal_ctes=direct_parents,
        output_columns=unique(
            [
                c.with_grain(query_datasource.grain)
                for c in query_datasource.output_concepts
                + (
                    [query_datasource.presence_marker]
                    if query_datasource.presence_marker is not None
                    else []
                )
            ],
            "address",
        ),
        grain=direct_parents[0].grain,
        operator=query_datasource.set_operator.value,
        order_by=query_datasource.ordering,
        partial_concepts=query_datasource.partial_concepts,
        rollup_concepts=query_datasource.rollup_concepts,
    )


class _CteSources(NamedTuple):
    parents: list[CTE | UnionCTE]
    source_map: dict[str, list[str]]
    existence_map: dict[str, list[str]]
    # one raw, non-constant BuildDatasource: the candidate for
    # inline-datasource folding
    leaf: BuildDatasource | None


def _merged_sources(
    query_datasource: QueryDatasource,
    name_map: dict[str, str],
    built: dict[int, CTE | UnionCTE],
) -> _CteSources:
    parents: list[CTE | UnionCTE] = []
    for datasource in query_datasource.datasources:
        if isinstance(datasource, QueryDatasource):
            sub_datasource = datasource
        else:
            sub_datasource = datasource_to_query_datasource(datasource)
        parents.append(datasource_to_cte(sub_datasource, name_map, built))
    source_map, existence_map = generate_source_map(query_datasource, list(parents))
    return _CteSources(parents, source_map, existence_map, None)


def _single_sources(query_datasource: QueryDatasource) -> _CteSources:
    """Render directly from the base datasource; the two maps are one dict."""
    source = query_datasource.base_datasource
    leaf: BuildDatasource | None = None
    # constant datasets have no actual source; render without FROM
    if source is None or source.name == CONSTANT_DATASET:
        source_map: dict[str, list[str]] = {k: [] for k in query_datasource.source_map}
    else:
        source_map = {
            k: [] if not v else [source.safe_identifier]
            for k, v in query_datasource.source_map.items()
        }
        if isinstance(source, BuildDatasource):
            leaf = source
    return _CteSources([], source_map, source_map, leaf)


def _cte_joins(
    query_datasource: QueryDatasource, parents: list[CTE | UnionCTE]
) -> list[Join | UnnestJoin]:
    final_joins: list[Join | UnnestJoin] = [
        base_join_to_join(join, [x for x in parents if isinstance(x, (CTE, UnionCTE))])
        for join in query_datasource.joins
    ]
    # two merged copies of one datasource can each join a CTE from their own
    # base; rendered as is, that CTE is aliased twice, or each side is joined
    # onto the other (`a LEFT JOIN b` beside `b RIGHT JOIN a`)
    rights = [j.right.name for j in final_joins if isinstance(j, Join)]
    if len(rights) != len(set(rights)) or _mirrored_joins(final_joins):
        final_joins = coalesce_duplicate_joins(final_joins)
    return final_joins


def _passthrough_columns(query_datasource: QueryDatasource) -> list[BuildConcept]:
    output_addresses = {c.address for c in query_datasource.output_concepts}
    partial_addresses = {c.address for c in query_datasource.partial_concepts}
    return [
        c
        for c in query_datasource.input_concepts
        if c.address not in output_addresses
        and c.address in partial_addresses
        and c.address in query_datasource.source_map
        and c.pseudonyms
    ]


def _cte_class(
    query_datasource: QueryDatasource, leaf: BuildDatasource | None
) -> tuple[type[CTE], dict]:
    if query_datasource.source_type == SourceType.RECURSIVE:
        return RecursiveCTE, {}
    if leaf is not None:
        return DatasourceCTE, {"datasource": leaf}
    return CTE, {}


def _validate_mapped_outputs(cte: CTE) -> None:
    mapped_canonical = {
        c.canonical_address for c in cte.output_columns if c.address in cte.source_map
    }
    mapped_pseudonyms: set[str] = set()
    for c in cte.output_columns:
        if c.address in cte.source_map:
            mapped_pseudonyms.update(c.pseudonyms)
    for x in cte.output_columns:
        if (
            x.address not in cte.source_map
            and not any(y in cte.source_map for y in x.pseudonyms)
            and x.canonical_address not in mapped_canonical
            and x.address not in mapped_pseudonyms
        ):
            raise ValueError(
                f"Missing {x.address} in {cte.source_map}, source map {cte.source.source_map.keys()} "
            )


def _datasource_to_cte(
    query_datasource: QueryDatasource,
    name_map: dict[str, str],
    built: dict[int, CTE | UnionCTE],
) -> CTE | UnionCTE:
    if query_datasource.source_type == SourceType.UNION:
        return _union_to_cte(query_datasource, name_map, built)
    if len(query_datasource.datasources) > 1 or any(
        isinstance(x, QueryDatasource) for x in query_datasource.datasources
    ):
        sources = _merged_sources(query_datasource, name_map, built)
    else:
        sources = _single_sources(query_datasource)
    source_map, existence_map = sources.source_map, sources.existence_map

    marker = query_datasource.presence_marker
    if marker is not None:
        source_map[marker.address] = []
    human_id = generate_cte_name(query_datasource.identifier, name_map)
    final_joins = _cte_joins(query_datasource, sources.parents)
    base_name, base_alias = resolve_cte_base_name_and_alias_v2(
        human_id, query_datasource, source_map, final_joins
    )
    parents = _referenced_parents(
        sources.parents,
        query_datasource.base_datasource,
        source_map,
        existence_map,
        final_joins,
    )
    cte_class, extra_kwargs = _cte_class(query_datasource, sources.leaf)
    passthrough_columns = _passthrough_columns(query_datasource)
    cte = cte_class(
        name=human_id,
        source=query_datasource,
        # output columns are what are selected/grouped by
        output_columns=unique(
            [
                c.with_grain(query_datasource.grain)
                for c in query_datasource.output_concepts
                + passthrough_columns
                + ([marker] if marker is not None else [])
            ],
            "address",
        ),
        source_map=source_map,
        existence_source_map=existence_map,
        joins=final_joins,
        grain=query_datasource.grain,
        group_to_grain=query_datasource.group_required,
        # we restrict parent_ctes to one level
        # as this set is used as the base for rendering the query; same-name
        # copies stay until `_process_query`'s dedupe merges them
        parent_ctes=assume_unique(parents),
        condition=query_datasource.condition,
        partial_concepts=query_datasource.partial_concepts,
        rollup_concepts=query_datasource.rollup_concepts,
        nullable_concepts=query_datasource.nullable_concepts,
        join_derived_concepts=query_datasource.join_derived_concepts,
        hidden_concepts=query_datasource.hidden_concepts,
        region_zero_filled=query_datasource.region_zero_filled,
        zero_filled=query_datasource.zero_filled,
        distinct_counts=query_datasource.distinct_counts,
        at_grain_aggregates=query_datasource.at_grain_aggregates,
        partial_sources=query_datasource.partial_sources,
        grouping_sets=query_datasource.grouping_sets,
        base_name_override=base_name,
        base_alias_override=base_alias,
        order_by=query_datasource.ordering,
        limit=query_datasource.limit,
        **extra_kwargs,
    )
    if CONFIG.validate_missing:
        _validate_mapped_outputs(cte)
    return cte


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


# id(environment) -> (weak handle, {stamp: {join key: BuildCaches}}). Same
# identity idiom + mutation stamp as domain_graph._MINTED_CACHE.
_SESSION_CACHE_STORE: dict[int, tuple] = {}

# Stamp generations retained per environment. More than one because refresh
# planning alternates between two long-lived states, the full environment and
# the probes' hidden-datasource window (see execution/state/isolation.py, which
# restores the stamp on exit exactly when content is restored); a single
# generation would rebuild the baseline on every alternation.
_SESSION_CACHE_GENERATIONS = 4


def _evict_session_caches(key: int, _dead) -> None:
    _SESSION_CACHE_STORE.pop(key, None)


def _session_build_caches(
    environment: Environment,
    scoped_joins: list[tuple[str, str, JoinType]] | None,
) -> BuildCaches:
    """The BuildCaches bundle for this (environment state, scoped-join set),
    reused across statements. Every entry in the bundle is a pure function of
    the author environment and the folded join set, so it stays valid exactly
    until either changes. The stamp covers every author mutation channel a
    build reads: the concept structure counter (rebinds and deletions only:
    a concept ADDED since is a new address no entry can already be keyed on,
    and `ensure_baseline` appends its unit to the cached baseline rather than
    rebuilding it), the datasource effective-write counter (content_version
    rather than mutations, so overlay push/pop and identical re-registrations
    do not evict the bundle), in-place datasource status
    flips (persist marks PUBLISHED without a dict write), datasource
    membership, and the alias map; env merges ride in the join key. While a
    concept overlay is live, the raw mutation counter is used instead so
    overlay-visible state is covered. Address/grain-keyed cache entries are
    only shareable under one join set, so a statement with its own scoped
    joins gets its own bundle. Correctness rests on a stamp identifying
    exactly one content state, which holds because counters only rewind on
    provably identical content."""
    stamp = environment.build_stamp()
    store_key = id(environment)
    cached = _SESSION_CACHE_STORE.get(store_key)
    if cached is None or cached[0]() is not environment:
        generations: OrderedDict[tuple, dict[tuple, BuildCaches]] = OrderedDict()
        _SESSION_CACHE_STORE[store_key] = (
            weakref.ref(environment, partial(_evict_session_caches, store_key)),
            generations,
        )
    else:
        generations = cached[1]
    bundles = generations.get(stamp)
    if bundles is None:
        bundles = {}
        generations[stamp] = bundles
        while len(generations) > _SESSION_CACHE_GENERATIONS:
            generations.popitem(last=False)
    else:
        generations.move_to_end(stamp)
    key = environment.materialize_join_key(scoped_joins)
    caches = bundles.get(key)
    if caches is None:
        caches = _inherited_caches(environment, scoped_joins, key) or BuildCaches()
        bundles[key] = caches
    return caches


# Priming a parent's bundle and forking it read and write the parent's caches,
# which sibling duplicates on other threads share.
_INHERIT_LOCK = RLock()


def _inherited_caches(
    environment: Environment,
    scoped_joins: list[tuple[str, str, JoinType]] | None,
    key: tuple,
) -> BuildCaches | None:
    """The bundle of the environment this one was duplicated from, rebased
    onto this one. A duplicate builds, name for name, what its parent builds
    wherever it still holds its parent's concepts, so the parent's baseline is
    built once and each duplicate builds only what it added, rebound, or
    reads those through, instead of materializing the whole model again."""
    found = environment.origin_changes()
    if found is None:
        return None
    parent, changed = found
    # an alias origin names another concept's build; left to a full build
    if changed and environment.alias_origin_lookup:
        return None
    with _INHERIT_LOCK:
        held = _session_build_caches(parent, scoped_joins)
        donor = held.env_baselines.get(key) or _shared_baseline(
            parent, held, _baseline_factory(parent, held, scoped_joins)
        )
        dirty = dependents(parent, environment, changed, key) if changed else set()
        if len(dirty) * 2 > len(donor.units):
            return None
        try:
            caches = held.fork(dirty)
        except RuntimeError:
            # the parent is planning on another thread, writing these caches
            return None
        factory = _baseline_factory(environment, caches, scoped_joins)
        caches.env_baselines[key] = environment._materialize_factory(
            rebase_locals(donor, dirty),
            factory.pseudonym_map,
            factory.grain_build_cache,
            caches.canonical_build_cache,
            caches.datasource_build_cache,
            caches.scoped_joins,
            caches.multi_select_build_cache,
        ).build_environment_rebased(environment, donor, dirty)
        return caches


def _baseline_factory(
    environment: Environment,
    caches: BuildCaches,
    scoped_joins: list[tuple[str, str, JoinType]] | None,
) -> Factory:
    if scoped_joins:
        caches.scoped_joins = scoped_joins
    if environment.merges:
        existing = set(caches.scoped_joins)
        caches.scoped_joins = caches.scoped_joins + [
            m for m in environment.merges if m not in existing
        ]
    caches.sync_pseudonym_map(environment)
    return Factory(
        environment=environment,
        canonical_build_cache=caches.canonical_build_cache,
        multi_select_build_cache=caches.multi_select_build_cache,
        grain_build_cache=caches.grain_build_cache,
        pseudonym_map=caches.pseudonym_map,
        scoped_joins=caches.scoped_joins,
    )


def _shared_baseline(environment: Environment, caches: BuildCaches, factory: Factory):
    return environment.shared_baseline(
        caches.env_baselines,
        pseudonym_map=factory.pseudonym_map,
        grain_build_cache=factory.grain_build_cache,
        canonical_build_cache=caches.canonical_build_cache,
        multi_select_build_cache=caches.multi_select_build_cache,
        datasource_build_cache=caches.datasource_build_cache,
        scoped_joins=caches.scoped_joins,
    )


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
    ds = get_query_node(
        environment,
        statement.as_lineage(environment),
        scoped_joins=scoped_joins,
        build_lineage_sink=build_lineage_sink,
    )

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


def flatten_ctes(input: CTE | UnionCTE) -> list[CTE | UnionCTE]:
    output = [input]
    for cte in input.parent_ctes:
        output += flatten_ctes(cte)
    return output


def _validate_persist_projection(
    statement: PersistStatement, select: ProcessedQuery
) -> None:
    """Reject a persist whose plan cannot render every column it declares.

    The write is positional: the select's Nth column lands in the datasource's
    Nth declared column, so a projection short one column shifts every column
    after it. The warehouse may not catch that (compatible shifted types, or a
    trailing column restoring the count), so the check runs here before any
    SQL is sent."""
    declared = [c for c in statement.datasource.columns if c.is_concrete]
    missing = unrenderable_outputs(
        select.base, [c.concept for c in declared], select.scoped_merge_map
    )
    if not missing:
        return
    aliases = {c.concept.address: c.alias for c in declared}
    detail = ", ".join(f"{aliases[address]} ({address})" for address in missing)
    target = statement.address
    raise UnresolvableQueryException(
        f"Persist to {target.location if isinstance(target, Address) else target}"
        f" would write "
        f"{len(declared) - len(missing)} of {len(declared)} declared columns: "
        f"the plan's final projection has no source for {detail}. Writing it "
        "would shift every later column into the wrong field."
    )


def _computes_cross_row(refs: Sequence[ConceptRef], environment: Environment) -> bool:
    """Whether any of `refs` computes an aggregate, group-to or window,
    directly or anywhere in its lineage."""
    pending = [ref.address for ref in refs]
    seen: set[str] = set()
    while pending:
        address = pending.pop()
        if address in seen:
            continue
        seen.add(address)
        concept = environment.concepts.get(address)
        if concept is None:
            continue
        if concept.derivation in CROSS_ROW_DERIVATIONS:
            return True
        pending.extend(source.address for source in concept.sources)
    return False


def _partition_scoped_stages(
    stages: Sequence[WhereClause], claim: WhereClause, environment: Environment
) -> list[WhereClause]:
    """Gate a partial datasource's build by its `complete where` claim.

    The claim's scalar atoms name the slice of the domain the target holds, and
    the unfiltered build already computes every projected aggregate inside that
    slice. A row gate that computes across rows, whether authored on the
    datasource or inside the claim itself, is evaluated in the same slice: the
    scalar atoms lead as their own stage and the cross-row conjuncts follow,
    so partition arms are proven complete over the slice rather than over the
    whole discriminator domain. A purely scalar gate is one conjunct either way
    and stays ANDed into stage 1."""
    conjuncts = (
        claim.conditional.decompose()
        if isinstance(claim.conditional, Conditional)
        else [claim.conditional]
    )
    cross_row = [
        c for c in conjuncts if _computes_cross_row(c.row_arguments, environment)
    ]
    if not cross_row and not (
        stages and _computes_cross_row(stages[0].row_arguments, environment)
    ):
        return prepend_where_stage(stages, claim)
    scalar = [c for c in conjuncts if not any(c is x for x in cross_row)]
    result = list(stages)
    if cross_row:
        gate = combine_staged_wheres([WhereClause(conditional=c) for c in cross_row])
        assert gate is not None
        result = prepend_where_stage(result, gate)
    if scalar:
        scope = combine_staged_wheres([WhereClause(conditional=c) for c in scalar])
        assert scope is not None
        result = [scope, *result]
    return result


def _lineage_operator(lineage: object) -> FunctionType | None:
    if isinstance(lineage, BuildAggregateWrapper):
        return lineage.function.operator
    return lineage.operator if isinstance(lineage, BuildFunction) else None


def _derives_null(
    concept: BuildConcept, nullable: set[str], memo: dict[str, bool]
) -> bool:
    if concept.address not in memo:
        memo[concept.address] = True  # a cycle stays conservative
        lineage = concept.lineage
        operator = _lineage_operator(lineage)
        args = [
            _derives_null(a, nullable, memo)
            for a in (lineage.concept_arguments if lineage else [])
        ]
        memo[concept.address] = (
            concept.address in nullable
            or concept.is_nullable
            or (
                operator not in NEVER_NULL_FUNCTIONS
                and (all(args) if operator == FunctionType.COALESCE else any(args))
                and bool(args)
            )
        )
    return memo[concept.address]


def written_nullable(select: ProcessedQuery) -> set[str]:
    """Addresses a write of `select` can store NULL in: a column any CTE holds
    NULL (its outer joins' padding included) and an output derived from one,
    such as `sum(v)` over a padded `v`."""
    nullable: set[str] = set()
    stack = list(select.ctes)
    while stack:
        cte = stack.pop()
        if isinstance(cte, UnionCTE):
            # a union holds NULL where an arm does
            stack.extend(cte.internal_ctes)
            continue
        nullable |= {c.address for c in cte.nullable_concepts}
    memo: dict[str, bool] = {}
    return {
        c.address
        for c in select.base.output_columns
        if _derives_null(c, nullable, memo)
    }


def _bind_written_nulls(datasource: Datasource, nullable: set[str]) -> None:
    """A datasource a persist creates binds `?` every column it writes NULL to,
    so a read of the copy keeps `x is not null` and a NOT NULL-by-default
    engine (ClickHouse) declares the column Nullable. In place: a later
    redeclaration prunes this same object."""
    for column in datasource.columns:
        if column.concept.address in nullable and not column.is_nullable:
            column.modifiers = [*column.modifiers, Modifier.NULLABLE]


def process_persist(
    environment: Environment,
    statement: PersistStatement,
    hooks: list[BaseHook] | None = None,
) -> ProcessedQueryPersist:
    ds: Datasource = environment.datasources.get(
        statement.datasource.identifier, statement.datasource
    )
    original_status = ds.status
    # For partial datasources, scope the source query to the partition condition so
    # the planner treats sources with matching non_partial_for as non-partial and
    # selects them directly rather than resorting to a covering union.
    select_stmt = statement.select
    # Inject an authored `complete where` whether the partiality comes from the
    # `partial datasource` keyword or from a `~` column; both must gate the
    # write. A datasource created from a persist-with-WHERE already embeds the
    # condition in its SELECT, and injecting again would duplicate it (and push
    # its HAVING atoms into a pre-aggregation WHERE).
    if ds.non_partial_for and not ds.non_partial_for_embedded:
        select_stmt = replace(
            select_stmt,
            where_clauses=_partition_scoped_stages(
                select_stmt.where_clauses, ds.non_partial_for, environment
            ),
        )
    # set to unpublished to avoid circular refs
    try:
        ds.status = DatasourceState.UNPUBLISHED
        select = process_query(
            environment=environment, statement=select_stmt, hooks=hooks
        )
    finally:
        ds.status = original_status
    _validate_persist_projection(statement, select)
    if statement.datasource.identifier not in environment.datasources:
        _bind_written_nulls(statement.datasource, written_nullable(select))

    arg_dict = {k: v for k, v in select.__dict__.items()}
    partition_by: list[str] = []
    partition_types: list[DataType] = []
    for addr in statement.partition_by:
        for c in statement.datasource.columns:
            if c.concept.address == addr and c.is_concrete:
                partition_by.append(c.alias)  # type: ignore
                partition_types.append(c.concept.output_datatype)
                break
    return ProcessedQueryPersist(
        **arg_dict,
        output_to=MaterializedDataset(address=statement.address),
        persist_mode=statement.persist_mode,
        partition_by=partition_by,
        datasource=statement.datasource,
        partition_types=partition_types,
        create_mode=statement.create_mode,
    )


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
