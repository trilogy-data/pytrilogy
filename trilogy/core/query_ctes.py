"""A planned node's CTEs: its source map, base name and alias, joins and
class."""

from collections import defaultdict
from functools import partial
from math import ceil
from typing import NamedTuple

from trilogy.constants import CONFIG
from trilogy.core.constants import CONSTANT_DATASET
from trilogy.core.enums import SourceType
from trilogy.core.ergonomics import generate_cte_names
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.datasource.address import Address
from trilogy.core.models.execute.cte import CTE, CTEJoin, DatasourceCTE, UnionCTE
from trilogy.core.models.execute.datasource import QueryDatasource, SourceJoin
from trilogy.core.models.execute.joins import Join, coalesce_duplicate_joins
from trilogy.core.models.execute.recursive_cte import RecursiveCTE
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.utility import assume_unique, unique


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
