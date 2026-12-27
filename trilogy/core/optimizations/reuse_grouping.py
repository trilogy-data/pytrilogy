"""Read aggregates off a grouping already made of the same rows.

A consumer ``C`` groups the rows of ``X`` on ``K``, joined on ``K`` to ``G``,
which grouped the same rows on ``K`` itself:

    G as (select k, sum(v) as gate from X group by k having sum(v) > 5)
    C as (select X.k, sum(X.v) from X inner join G on X.k = G.k group by X.k)

The join keeps or drops a group whole, so each group ``C`` aggregates is the
one ``G`` did: ``G`` computes ``C``'s aggregates beside its own and ``C`` reads
its rows, ungrouped. A WHERE over an aggregate the select shows plans this way,
the two being different values of one expression (over every row, over the rows
the WHERE kept) that are equal exactly when the plan has this shape.

The join may instead stand below ``C``, in a relation other consumers read too:
``C`` then reads ``G`` under that relation's WHERE, if it tests ``G`` alone.

``C`` may join other relations unique on their keys, off ``K`` or ``G``. It may
read ``X`` through its aggregates and ``K`` alone: a test of another column of
``X`` splits a group. With no ``K``, ``C`` is one row even over none, so nothing
it reads may drop the row of ``G``.
"""

from __future__ import annotations

from collections.abc import Iterable

from trilogy.core.enums import JoinType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.pairs import pair_matches_nulls
from trilogy.core.optimizations.base_optimization import MergedCTEMap, OptimizationRule
from trilogy.core.optimizations.identity_group import unique_key
from trilogy.core.optimizations.utils import output_addresses
from trilogy.utility import UniqueList, append_new, unique


def _reads(cte: CTE, name: str) -> set[str]:
    return {a for a, sources in cte.source_map.items() if name in sources}


def _group_keys(cte: CTE) -> set[str]:
    return {c.address for c in cte.group_concepts}


def _computed_over(cte: CTE, concept: BuildConcept) -> set[str]:
    """The relations `cte` reads to compute `concept`."""
    sources = cte.source_map.get(concept.address)
    if sources or concept.lineage is None:
        return set(sources or [])
    return {
        name
        for arg in concept.lineage.concept_arguments
        for name in _computed_over(cte, arg)
    }


def _row_columns(cte: CTE, concept: BuildConcept, moved: set[str]) -> set[str]:
    """The columns `cte` reads to show `concept`, beside the `moved` aggregates."""
    if concept.address in moved:
        return set()
    if cte.source_map.get(concept.address) or concept.lineage is None:
        return {concept.address}
    return {
        column
        for arg in concept.lineage.concept_arguments
        for column in _row_columns(cte, arg, moved)
    }


def _shown_columns(cte: CTE) -> set[str]:
    """The columns `cte` reads to compute its outputs."""
    return {a for c in cte.output_columns for a in _row_columns(cte, c, set())}


def _row_keys(cte: CTE, rows: CTE | UnionCTE) -> set[str] | None:
    """The keys `cte` groups `rows` on; None where it groups on a value it
    computes. What it groups on beside them is of a relation joined on them."""
    if not all(cte.source_map.get(k) for k in _group_keys(cte)):
        return None
    return {k for k in _group_keys(cte) if rows.name in cte.source_map[k]}


def _plain_grouping(cte: CTE | UnionCTE) -> bool:
    return (
        isinstance(cte, CTE)
        and cte.group_to_grain
        and cte.grouping_sets is None
        and not cte.semi_join_filters
        and not cte.existence_source_map
        and not cte.inlined_parents
        and cte.limit is None
    )


def _groups_whole(grouping: CTE, rows: CTE | UnionCTE) -> bool:
    """`grouping` reads every row of `rows` and nothing else."""
    return (
        _plain_grouping(grouping)
        and not grouping.joins
        and [p.name for p in grouping.parent_ctes] == [rows.name]
        and grouping.condition_placement.where is None
        and grouping.condition_placement.qualify is None
    )


def _aggregates(cte: CTE, concepts: Iterable[BuildConcept]) -> UniqueList[BuildConcept]:
    """The aggregates `cte` computes to show `concepts`, a stored one it
    re-aggregates among them."""
    resummed = {c.address for c in cte.rollup_concepts}
    found: UniqueList[BuildConcept] = UniqueList()
    for concept in concepts:
        if concept.address in resummed:
            append_new(found, concept)
            continue
        if cte.source_map.get(concept.address) or concept.lineage is None:
            continue
        if isinstance(concept.lineage, BuildAggregateWrapper):
            append_new(found, concept)
            continue
        for inner in _aggregates(cte, concept.lineage.concept_arguments):
            append_new(found, inner)
    return found


def _pairs_whole_key(join: Join, rows: CTE | UnionCTE, keys: set[str]) -> bool:
    """`join` pairs each group of `rows` with its row of the grouping, the NULL
    one too."""
    nullable = (
        {c.address for c in rows.nullable_concepts}
        if isinstance(rows, CTE)
        else output_addresses(rows)
    )
    pairs = join.pairs or []
    return (
        join.join_type == JoinType.INNER
        and not join.has_predicate
        and all(
            pair.node.name == rows.name
            and pair.left.address == pair.right.address
            and (
                pair.left.address not in nullable
                or pair_matches_nulls(pair, join.modifiers)
            )
            for pair in pairs
        )
        and {pair.left.address for pair in pairs} == keys
    )


def _keeps_one_row(join: Join, rows: CTE | UnionCTE, keys: set[str]) -> bool:
    """`join` adds no row to a group, and reads `rows` by its key alone."""
    if join.join_type not in (JoinType.INNER, JoinType.LEFT_OUTER):
        return False
    pairs = join.pairs or []
    right = join.right
    one_row = isinstance(right, CTE) and (
        right.at_most_one_row or right.aggregates_all_rows
    )
    unique_on = set[str]() if one_row else unique_key(right)
    return (
        not join.has_predicate
        and unique_on is not None
        and unique_on <= {pair.right.address for pair in pairs}
        and all(
            pair.node.name != rows.name or pair.left.address in keys for pair in pairs
        )
    )


def _drops_a_row(cte: CTE, joins: list[Join], grouping: CTE) -> bool:
    return (
        cte.condition is not None
        or grouping.condition is not None
        or any(
            j.join_type != JoinType.LEFT_OUTER and j.right.name != grouping.name
            for j in joins
        )
    )


def _ancestors(cte: CTE) -> list[CTE]:
    """The CTEs `cte` reads, however far up, nearest first."""
    found: dict[str, CTE] = {}
    queue: list[CTE | UnionCTE] = [*cte.parent_ctes]
    while queue:
        node = queue.pop(0)
        if isinstance(node, CTE) and node.name not in found:
            found[node.name] = node
            queue.extend(node.parent_ctes)
    return list(found.values())


def _joined_below(cte: CTE) -> tuple[CTE, CTE, CTE | UnionCTE] | None:
    """The relation `cte` groups, where it joins rows to a grouping of them and
    drops only whole groups; with that grouping and the rows."""
    if len(cte.parent_ctes) != 1 or cte.condition is not None:
        return None
    below = cte.parent_ctes[0]
    if (
        not isinstance(below, CTE)
        or below.group_to_grain
        or below.limit is not None
        or below.inlined_parents
        or below.semi_join_filters
        or below.existence_source_map
        or below.condition_placement.qualify is not None
        or len(below.joins) != 1
    ):
        return None
    own = below.joins[0]
    rows = next((p for p in below.parent_ctes if p.name == below.base_name), None)
    if rows is None or not isinstance(own, Join) or not isinstance(own.right, CTE):
        return None
    grouping, keys = own.right, _group_keys(own.right)
    tested = below.condition.row_arguments if below.condition is not None else ()
    if (
        not keys
        or not _groups_whole(grouping, rows)
        or not _pairs_whole_key(own, rows, keys)
        or any(below.source_map.get(a) != [rows.name] for a in _shown_columns(cte))
        or any(
            c.address not in keys and below.source_map.get(c.address) != [grouping.name]
            for c in tested
        )
    ):
        return None
    return below, grouping, rows


class ReuseGrouping(OptimizationRule):
    def optimize(
        self, cte: CTE | UnionCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> tuple[bool, MergedCTEMap | None]:
        if not isinstance(cte, CTE) or not _plain_grouping(cte):
            return False, None
        if not cte.joins:
            return self._reuse_below(cte), None
        rows = next((p for p in cte.parent_ctes if p.name == cte.base_name), None)
        joins = [j for j in cte.joins if isinstance(j, Join)]
        if rows is None or len(joins) != len(cte.joins):
            return False, None
        keys = _row_keys(cte, rows)
        if keys is None:
            return False, None
        for grouping in _ancestors(cte):
            if not (_groups_whole(grouping, rows) and _group_keys(grouping) == keys):
                continue
            if not keys and _drops_a_row(cte, joins, grouping):
                continue
            own = next((j for j in joins if j.right.name == grouping.name), None)
            if own is None:
                if grouping.condition is not None:
                    continue
            elif not _pairs_whole_key(own, rows, keys):
                continue
            if self._reuse(cte, own, grouping, rows, joins, keys):
                return True, None
        return False, None

    def _reuse_below(self, cte: CTE) -> bool:
        found = _joined_below(cte)
        if found is None:
            return False
        below, grouping, rows = found
        keys = _row_keys(cte, below)
        if keys != _group_keys(grouping):
            return False
        if not self._reuse(cte, None, grouping, below, [], keys, rows):
            return False
        if below.condition is not None:
            cte.condition = below.condition
            for c in below.condition.row_arguments:
                cte.source_map[c.address] = [grouping.name]
                cte.source.source_map[c.address] = {grouping.source}
        return True

    def _reuse(
        self,
        cte: CTE,
        own: Join | None,
        grouping: CTE,
        rows: CTE | UnionCTE,
        joins: list[Join],
        keys: set[str],
        grouped: CTE | UnionCTE | None = None,
    ) -> bool:
        """`rows` is what `cte` reads, `grouped` what `grouping` does."""
        if not all(_keeps_one_row(j, rows, keys) for j in joins if j is not own):
            return False
        shown = [*cte.output_columns]
        if cte.condition is not None:
            shown.extend(cte.condition.row_arguments)
        moved = _aggregates(cte, shown)
        if any(_computed_over(cte, c) - {rows.name} for c in moved):
            return False
        row_reads = _reads(cte, rows.name) - keys
        computed = {c.address for c in moved}
        if any(row_reads & _row_columns(cte, c, computed) for c in shown):
            return False
        reads = _shown_columns(cte) if grouped else _reads(cte, rows.name)
        source = grouped or rows
        needed = {a for c in moved for a in _row_columns(cte, c, set())}
        if needed & reads - (output_addresses(source) - source.hidden_concepts):
            return False
        self.log(f"{cte.name} reads its aggregates off {grouping.name}")
        _compute_in(grouping, cte, source, reads, moved)
        _read_through(cte, own, grouping, rows, moved, row_reads)
        return True


def _compute_in(
    grouping: CTE,
    cte: CTE,
    rows: CTE | UnionCTE,
    reads: set[str],
    moved: list[BuildConcept],
) -> None:
    present = output_addresses(grouping)
    for concept in moved:
        grouping.hidden_concepts.discard(concept.address)
        if concept.address in present:
            continue
        append_new(grouping.output_columns, concept)
        append_new(grouping.source.output_concepts, concept)
    for address in reads:
        grouping.source_map.setdefault(address, [rows.name])
        grouping.source.source_map.setdefault(address, {rows.source})
    resummed = unique(grouping.rollup_concepts + cte.rollup_concepts, "address")
    grouping.rollup_concepts = resummed
    grouping.source.rollup_concepts = [*resummed]
    grouping.partial_sources = {**grouping.partial_sources, **cte.partial_sources}
    grouping.distinct_counts = grouping.distinct_counts | cte.distinct_counts
    grouping.at_grain_aggregates = (
        grouping.at_grain_aggregates | cte.at_grain_aggregates
    )
    grouping.collapsed_filters = grouping.collapsed | cte.collapsed


def _read_through(
    cte: CTE,
    own: Join | None,
    grouping: CTE,
    rows: CTE | UnionCTE,
    moved: list[BuildConcept],
    row_reads: set[str],
) -> None:
    cte.joins = [j for j in cte.joins if j is not own]
    for other in cte.joins:
        if isinstance(other, Join):
            other.repoint(lambda node: grouping if node.name == rows.name else node)
    cte.parent_ctes = unique(
        [grouping if p.name == rows.name else p for p in cte.parent_ctes], "name"
    )
    source = cte.source
    if own is not None:
        source.datasources = [d for d in source.datasources if d is not grouping.source]
    source.datasources = [
        grouping.source if d.identifier == rows.source.identifier else d
        for d in source.datasources
    ]
    if source.base_datasource is not None:
        source.base_datasource = grouping.source
    for address in row_reads:
        del cte.source_map[address]
        source.source_map.pop(address, None)
    for address, sources in cte.source_map.items():
        if rows.name in sources:
            cte.source_map[address] = [grouping.name]
            source.source_map[address] = {grouping.source}
    for concept in moved:
        cte.source_map[concept.address] = [grouping.name]
        source.source_map[concept.address] = {grouping.source}
    cte.rollup_concepts = []
    source.rollup_concepts = []
    cte.base_name_override = grouping.name
    cte.base_alias_override = grouping.name
    cte.regroup(False)
