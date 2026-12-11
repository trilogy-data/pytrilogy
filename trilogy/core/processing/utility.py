from __future__ import annotations

from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from types import MappingProxyType
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from trilogy.core import graph as nx

from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    Derivation,
    FunctionType,
    Granularity,
    JoinType,
    Purpose,
)
from trilogy.core.models.author import ConceptRef
from trilogy.core.models.build import (
    BoolExpr,
    BuildConcept,
    BuildDatasource,
    BuildFunction,
    BuildGrain,
    generate_concept_name,
)
from trilogy.core.models.execute import (
    CTE,
    Join,
    QueryDatasource,
    SourceJoin,
    UnionCTE,
    UnnestJoin,
)
from trilogy.core.processing.aggregate_rollup import sourced_arguments
from trilogy.core.processing.condition_utility import decompose_condition
from trilogy.core.statements.author import MultiSelectStatement, SelectStatement
from trilogy.core.statements.execute import ProcessedQuery
from trilogy.utility import unique


class NodeType(Enum):
    CONCEPT = 1
    NODE = 2


@dataclass
class GroupRequiredResponse:
    target: BuildGrain
    upstream: BuildGrain
    required: bool


def padding(x: int) -> str:
    return "\t" * x


def calculate_graph_relevance(
    g: nx.Graph | nx.DiGraph, subset_nodes: set[str], concepts: set[BuildConcept]
) -> int:
    """Calculate the relevance of each node in a graph.
    Relevance is used to prune irrelevant nodes from the graph.
    """
    concept_lookup = {c.address: c for c in concepts}
    relevance = 0
    for node in g.nodes:
        if node not in subset_nodes:
            continue
        if g.nodes[node]["type"] != NodeType.CONCEPT:
            continue
        concept = concept_lookup[node]
        # a single row concept can always be crossjoined
        if concept.granularity == Granularity.SINGLE_ROW:
            continue
        if concept.derivation == Derivation.CONSTANT:
            continue
        # if it's an aggregate up to an arbitrary grain, it can be joined in later
        if concept.purpose == Purpose.METRIC:
            if not concept.grain:
                continue
            if len(concept.grain.components) == 0:
                continue
        relevance += 1
    return relevance


def get_disconnected_components(
    concept_map: dict[str, set[BuildConcept]],
) -> tuple[int, list]:
    """Find if any of the datasources are not linked"""
    from trilogy.core import graph as nx

    graph = nx.Graph()
    all_concepts = set()
    for datasource, concepts in concept_map.items():
        graph.add_node(datasource, type=NodeType.NODE)
        for concept in concepts:
            graph.add_node(concept.address, type=NodeType.CONCEPT)
            graph.add_edge(datasource, concept.address)
            all_concepts.add(concept)
    sub_graphs = list(nx.connected_components(graph))
    sub_graphs = [
        x for x in sub_graphs if calculate_graph_relevance(graph, x, all_concepts) > 0
    ]
    return len(sub_graphs), sub_graphs


def join_left_sources(join: SourceJoin) -> list[BuildDatasource | QueryDatasource]:
    """Every source the join reads on its left: the declared left side and
    each key pair's source (the ON clause can reach past the declared side)."""
    sources: dict[str, BuildDatasource | QueryDatasource] = {}
    if join.left is not None:
        sources[join.left.identifier] = join.left
    for pair in join.pairs or []:
        sources.setdefault(pair.node.identifier, pair.node)
    return list(sources.values())


def _descend_all(concept: BuildConcept) -> bool:
    return True


def _as_is(concept: BuildConcept) -> BuildConcept:
    return concept


def walk_lineage(
    starts: Iterable[BuildConcept],
    descend: Callable[[BuildConcept], bool] = _descend_all,
    resolve: Callable[[BuildConcept], BuildConcept] = _as_is,
    partials: Mapping[str, BuildConcept] = MappingProxyType({}),
) -> list[BuildConcept]:
    """Every concept reachable from `starts` through the lineage arguments of
    those `descend` accepts, `starts` included, each once, in visit order.
    `resolve` maps each argument before it is visited. With `partials`, the
    walk follows what a plan reads: an aggregate elected to re-aggregate a
    partial reads that partial (`aggregate_rollup.sourced_arguments`)."""
    out: dict[str, BuildConcept] = {}
    stack = list(starts)
    while stack:
        concept = stack.pop()
        if concept.address in out:
            continue
        out[concept.address] = concept
        if concept.lineage is not None and descend(concept):
            stack.extend(resolve(arg) for arg in sourced_arguments(concept, partials))
    return list(out.values())


PADS_RIGHT_JOIN_TYPES = (JoinType.LEFT_OUTER, JoinType.FULL)
PADS_LEFT_JOIN_TYPES = (JoinType.RIGHT_OUTER, JoinType.FULL)


def joined_right_ids(joins: Iterable[SourceJoin | UnnestJoin]) -> set[str]:
    """Identifiers of the sources joined in as a right side."""
    return {join.right.identifier for join in joins if isinstance(join, Join)}


def left_deep_joins(
    joins: list[SourceJoin | UnnestJoin], base_ids: Collection[str] = ()
) -> list[tuple[SourceJoin, frozenset[str]]]:
    """Each base join with everything joined before it: joins are left-deep,
    so a RIGHT/FULL pads that whole accumulated input, not just its operand."""
    joined = set(base_ids)
    out: list[tuple[SourceJoin, frozenset[str]]] = []
    for join in joins:
        if not isinstance(join, Join):
            continue
        joined |= {source.identifier for source in join_left_sources(join)}
        out.append((join, frozenset(joined)))
        joined.add(join.right.identifier)
    return out


JoinSequence = tuple[tuple[frozenset[int], int, JoinType], ...]


def join_sequence(
    joins: Sequence[SourceJoin | UnnestJoin], parent_ids: Sequence[str]
) -> JoinSequence | None:
    """Each join's left and right parents by position, and its type; None if
    a join reads a source that is no parent."""
    position = {ident: i for i, ident in enumerate(parent_ids)}
    out = []
    for join in joins:
        if not isinstance(join, Join):
            continue
        sides = [s.identifier for s in join_left_sources(join)] + [
            join.right.identifier
        ]
        if any(ident not in position for ident in sides):
            return None
        left = frozenset(position[ident] for ident in sides[:-1])
        out.append((left, position[sides[-1]], join.join_type))
    return tuple(out)


def _keeps(join_type: JoinType) -> tuple[bool, bool]:
    """Whether the join keeps its right side's, and its left's, unmatched rows."""
    return join_type in PADS_LEFT_JOIN_TYPES, join_type in PADS_RIGHT_JOIN_TYPES


def keep_planned_join_types(
    joins: Sequence[SourceJoin | UnnestJoin],
    parent_ids: Sequence[str],
    planned: JoinSequence,
) -> None:
    """Retype a join that now keeps a side's unmatched rows its planned type
    dropped back to the planned type, where the joins pair the same parents
    in the same order. A parent narrowed under it lost only rows the planned
    type rejects, so the planned type returns the rows it did."""
    current = join_sequence(joins, parent_ids)
    if current is None or [c[:2] for c in current] != [p[:2] for p in planned]:
        return
    base = [join for join in joins if isinstance(join, Join)]
    for join, (_, _, join_type) in zip(base, planned):
        now, then = _keeps(join.join_type), _keeps(join_type)
        if any(a and not b for a, b in zip(now, then)):
            join.join_type = join_type


def equivalent_addresses(concepts: Iterable[BuildConcept]) -> set[str]:
    """Every spelling (address and pseudonyms) of `concepts`."""
    return {
        equivalent
        for concept in concepts
        for equivalent in concept.equivalent_addresses
    }


def padded_by(join: SourceJoin, left: frozenset[str]) -> set[str]:
    """The sources `join` NULL-pads, `left` as from `left_deep_joins`."""
    padded = set(left) if join.join_type in PADS_LEFT_JOIN_TYPES else set()
    if join.join_type in PADS_RIGHT_JOIN_TYPES:
        padded.add(join.right.identifier)
    return padded


def padded_before(
    joins: list[SourceJoin | UnnestJoin], base_ids: Collection[str] = ()
) -> Iterator[tuple[SourceJoin, frozenset[str], set[str]]]:
    """`left_deep_joins`, each with the sources the joins before it pad. A
    join's own padding is read once the caller is done with it, so a caller
    that retypes the join pads by its new type."""
    padded: set[str] = set()
    for join, left in left_deep_joins(joins, base_ids):
        yield join, left, padded
        padded |= padded_by(join, left)


def padded_sources(
    joins: list[SourceJoin | UnnestJoin], base_ids: Collection[str] = ()
) -> set[str]:
    """Every source some join in `joins` NULL-pads."""
    padded: set[str] = set()
    pads_left = False
    for join in joins:
        if not isinstance(join, Join):
            continue
        join_type = join.join_type
        if join_type in PADS_LEFT_JOIN_TYPES:
            pads_left = True
            break
        if join_type is JoinType.LEFT_OUTER:
            padded.add(join.right.identifier)
    if not pads_left:
        # only a RIGHT/FULL pads the accumulated left input
        return padded
    padded = set()
    for join, left in left_deep_joins(joins, base_ids):
        padded |= padded_by(join, left)
    return padded


def can_lack_all(
    joins: list[SourceJoin | UnnestJoin],
    base_ids: Collection[str],
    holders: Collection[str],
) -> bool:
    """Whether a joined row can have every one of `holders` NULL-padded: a
    column they all carry renders coalesced, so it is NULL on such rows only."""
    lacks = not set(base_ids) & set(holders)
    for join in joins:
        if not isinstance(join, Join):
            continue
        held = join.right.identifier in holders
        if join.join_type is JoinType.LEFT_OUTER:
            continue
        if join.join_type is JoinType.FULL:
            lacks = lacks or not held
        else:
            lacks = not held and (lacks or join.join_type is JoinType.RIGHT_OUTER)
    return lacks


def unpadded_join_type(
    current: JoinType, left_present: bool, right_present: bool
) -> JoinType:
    """An outer `current` once a side every surviving row has a match on is
    no longer padded: a FULL keeps the other side's padding, a LEFT/RIGHT
    whose padded side is present is INNER."""
    pads_left = current in PADS_LEFT_JOIN_TYPES and not left_present
    pads_right = current in PADS_RIGHT_JOIN_TYPES and not right_present
    if pads_left and pads_right:
        return JoinType.FULL
    if pads_right:
        return JoinType.LEFT_OUTER
    if pads_left:
        return JoinType.RIGHT_OUTER
    if current in PADS_LEFT_JOIN_TYPES or current in PADS_RIGHT_JOIN_TYPES:
        return JoinType.INNER
    return current


def collect_applied_conditions(
    source: BuildDatasource | QueryDatasource,
) -> list[BoolExpr]:
    """The filter conditions every row of a parent branch passed: applied
    anywhere within its tree, but not under a side a join there pads, whose
    padded rows passed nothing."""
    out: list[BoolExpr] = []
    _collect_applied_conditions(source, out)
    return out


def _collect_applied_conditions(
    source: BuildDatasource | QueryDatasource, out: list[BoolExpr]
) -> None:
    if not isinstance(source, QueryDatasource):
        return
    if source.condition is not None:
        out.append(source.condition)
    joins = source.joins
    padded = padded_sources(joins) if joins else None
    for parent in source.datasources:
        if not padded or parent.identifier not in padded:
            _collect_applied_conditions(parent, out)


def row_applied_atoms(source: BuildDatasource | QueryDatasource) -> list[BoolExpr]:
    """The atoms of `applied_atoms` every row of `source` passed. A side joined
    in at a coarser grain says only that its keys belong to a kept row: a gate
    applied below `count(tag) by city` filtered the counted rows, not the rows
    joined to the count on `city` (`Filters.coarse_side_filters_no_row`), until
    a group collapses them to those keys again."""
    return [atom for atom, keys in _atoms_at(source) if keys is None]


def set_sources(source: QueryDatasource) -> set[str]:
    """The sources only a subselect of the condition reads: they feed no rows."""
    existence = source.existence_source_map
    fed = {
        s.identifier
        for address, sources in source.source_map.items()
        if address not in existence
        for s in sources
        if not isinstance(s, UnnestJoin)
    }
    return {s.identifier for sources in existence.values() for s in sources} - fed


def _atoms_at(
    source: BuildDatasource | QueryDatasource,
) -> list[tuple[BoolExpr, frozenset[str] | None]]:
    """Each applied atom with the keys at which the rows still passed it: a
    row's projection onto them is a kept row's (None: the row itself)."""
    if not isinstance(source, QueryDatasource):
        return []
    out: list[tuple[BoolExpr, frozenset[str] | None]] = [
        (atom, None)
        for atom in (decompose_condition(source.condition) if source.condition else [])
    ]
    # a set feeds no rows: a subselect's filters are its own
    skipped = padded_sources(source.joins) | {
        s.identifier
        for sources in source.existence_source_map.values()
        for s in sources
    }
    grain = frozenset(source.grain.components)
    parents = [p for p in source.datasources if p.identifier not in skipped]
    for parent in parents:
        held = frozenset(parent.grain.components)
        coarse = len(parents) > 1 and not grain <= held
        for atom, keys in _atoms_at(parent):
            if coarse and not _atom_keys(atom) <= held:
                keys = held if keys is None else keys & held
            out.append((atom, keys))
    if source.group_required:
        out = [(a, None if k is not None and grain <= k else k) for a, k in out]
    return out


def _atom_keys(atom: BoolExpr) -> set[str]:
    """The keys an atom's value is constant over: an aggregate's grain, a
    row argument's own address."""
    return {
        key
        for c in atom.row_arguments
        for key in (c.grain.components if c.is_aggregate else {c.address})
        if key != ALL_ROWS_ADDRESS
    }


def applied_atoms(source: BuildDatasource | QueryDatasource) -> list[BoolExpr]:
    """The AND atoms of `collect_applied_conditions`."""
    return [
        atom
        for condition in collect_applied_conditions(source)
        for atom in decompose_condition(condition)
    ]


def nullable_addresses_with_pseudonyms(
    datasource: BuildDatasource | QueryDatasource,
) -> set[str]:
    """Nullable address sets include each concept's pseudonyms, so a NULLABLE
    modifier sitting on the pre-merge address is still found when looked up
    under the merged target address."""
    out: set[str] = set()
    for concept in datasource.nullable_concepts:
        out.add(concept.address)
        out.update(concept.pseudonyms)
    return out


_EMPTY_ADDRS: frozenset[str] = frozenset()


def find_nullable_concepts(
    source_map: dict[str, set[BuildDatasource | QueryDatasource | UnnestJoin]],
    datasources: list[BuildDatasource | QueryDatasource],
    joins: list[SourceJoin | UnnestJoin],
) -> list[str]:
    """Give a set of datasources and joins, find the concepts
    that may contain nulls in the output set.
    """
    nullable_datasources = set()
    # ``identifier`` is an expensive recursive property; resolve it once per
    # datasource and reuse it below.
    ds_idents: list[tuple[BuildDatasource | QueryDatasource, str]] = [
        (x, x.identifier) for x in datasources
    ]
    typed_idents = [
        (x, i)
        for x, i in ds_idents
        if isinstance(x, (BuildDatasource, QueryDatasource))
    ]
    datasource_map = {i: x for x, i in typed_idents}

    nullable_addrs: dict[str, set[str]] = {
        i: nullable_addresses_with_pseudonyms(x) for x, i in typed_idents
    }
    output_addrs: dict[str, set[str]] = {
        i: {c.address for c in x.output_concepts} for x, i in typed_idents
    }
    right_ids = joined_right_ids(joins)
    base_ids = [i for _, i in typed_idents if i not in right_ids]
    # Only an outer join introduces NULLs: it pads the extended side. A join
    # keyed on a nullable column leaves the other side's columns as they are,
    # whether the NULL keys pair (null-safe) or drop (plain equality).
    for padded in padded_sources(joins, base_ids):
        padded_ds = datasource_map.get(padded)
        if padded_ds is not None:
            nullable_datasources.add(padded_ds)
    final_nullable = set()

    for k, v in source_map.items():
        local_nullable = [
            x for x, i in ds_idents if k in nullable_addrs.get(i, _EMPTY_ADDRS)
        ]
        nullable_matches = [
            k in nullable_addrs.get(i, _EMPTY_ADDRS)
            for x, i in ds_idents
            if k in output_addrs.get(i, _EMPTY_ADDRS)
        ]
        if all(nullable_matches) and len(nullable_matches) > 0:
            final_nullable.add(k)
        all_ds = set(local_nullable).union(nullable_datasources)
        if (
            nullable_datasources
            and set(v).issubset(all_ds)
            and can_lack_all(
                joins,
                base_ids,
                [i for x, i in ds_idents if x in v and x not in local_nullable],
            )
        ):
            final_nullable.add(k)
    return sorted(final_nullable)


def _resolve_output_target(
    cte: CTE | UnionCTE,
    target: BuildConcept | ConceptRef,
    scoped_merge_map: dict[str, str],
) -> tuple[BuildConcept, bool] | None:
    """The CTE column that renders `target`, and whether it must be re-aliased
    to the written name. None when the CTE cannot render it at all."""
    # first wins: a folded consumer's passthrough copy follows the CTE's own
    # column, whose lineage is the one this CTE renders
    mapping: dict[str, BuildConcept] = {}
    for column in cte.output_columns:
        mapping.setdefault(column.address, column)
    if target.address in mapping:
        return mapping[target.address], False
    for oc in cte.output_columns:
        if target.address in oc.pseudonyms:
            return oc, True
    # an in-query JOIN collapses a source onto its canonical target; the
    # target's column is present, render it under the written source name
    canonical = scoped_merge_map.get(target.address)
    if canonical is not None and canonical in mapping:
        return mapping[canonical], True
    return None


def unrenderable_outputs(
    cte: CTE | UnionCTE,
    targets: Sequence[BuildConcept | ConceptRef],
    scoped_merge_map: dict[str, str] | None = None,
) -> list[str]:
    """Target addresses `sort_select_output` would silently omit from the
    projection. A caller that cannot tolerate a short SELECT (a persist writes
    positionally) asks here and fails naming the column instead."""
    merge_map = scoped_merge_map or {}
    return [
        target.address
        for target in targets
        if _resolve_output_target(cte, target, merge_map) is None
    ]


def _parent_has_own(cte: CTE | UnionCTE, address: str, sources: list[str]) -> bool:
    """A source parent lists `address` as a column of its own (an arm column
    beside the TVF output it renames), which a lookup would read by the wrong
    name; render the alias through its lineage instead."""
    return any(
        parent.name in sources
        and any(c.address == address for c in parent.output_columns)
        for parent in cte.parent_ctes
    )


def sort_select_output_processed(
    cte: CTE | UnionCTE, query: SelectStatement | MultiSelectStatement | ProcessedQuery
) -> CTE | UnionCTE:
    if isinstance(query, ProcessedQuery):
        targets = query.output_columns
        hidden = query.hidden_columns
    else:
        targets = query.output_components
        hidden = query.hidden_components

    output_addresses = {c.address for c in targets}
    scoped_merge_map: dict[str, str] = (
        query.scoped_merge_map if isinstance(query, ProcessedQuery) else {}
    )

    def render_as(target, oc: BuildConcept) -> BuildConcept:
        # render `oc`'s column under the originally-written `target` name: the
        # same ALIAS rename `select oc as target` builds, so it renders through
        # `oc` (and whatever `oc` renders through) and the collapse rules pin
        # it to the consumed column exactly as they pin an authored alias.
        if (
            target.address not in cte.source_map
            and oc.address in cte.source_map
            and not _parent_has_own(cte, target.address, cte.source_map[oc.address])
        ):
            cte.source_map[target.address] = list(cte.source_map[oc.address])
        lineage = BuildFunction(
            operator=FunctionType.ALIAS,
            arguments=[oc],
            output_data_type=oc.datatype,
            output_purpose=oc.purpose,
        )
        return BuildConcept(
            name=target.name,
            canonical_name=generate_concept_name(lineage),
            namespace=target.namespace,
            lineage=lineage,
            derivation=Derivation.BASIC,
            datatype=oc.datatype,
            purpose=oc.purpose,
            grain=oc.grain,
            build_is_aggregate=oc.build_is_aggregate,
        )

    new_output: list[BuildConcept] = []
    for x in targets:
        # A target the CTE cannot render is dropped here; `unrenderable_outputs`
        # is the same resolution, asked ahead of time by callers that must fail
        # rather than emit a short projection.
        resolved = _resolve_output_target(cte, x, scoped_merge_map)
        if resolved is None:
            continue
        source, rename = resolved
        new_output.append(render_as(x, source) if rename else source)

    for oc in cte.output_columns:
        # add hidden back
        if oc.address not in output_addresses:
            new_output.append(oc)

    cte.hidden_concepts = {
        c.address
        for c in new_output
        if (c.address not in output_addresses or c.address in hidden)
    }
    cte.output_columns = unique(new_output, "address")
    return cte
