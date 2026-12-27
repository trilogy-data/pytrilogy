"""Drop a join between a relation and a projection of it.

A consumer ``C`` INNER-joins ``G`` and ``P``, where ``P`` reads ``G`` row for
row, on ``G``'s unique key: each row of ``P`` pairs with the row of ``G`` it
came from. ``P`` carries the columns ``C`` wants from ``G`` and the join goes.
`ReuseGrouping` leaves this shape when the grouping it folds away was joined
beside the gate it was folded into.

``P`` may also be a relation over rows ``G`` was joined to below, grouped or
not, that holds ``G``'s key: ``G``'s columns are one value per key, so ``P``
carries them from there.
"""

from __future__ import annotations

from trilogy.core.enums import JoinType
from trilogy.core.models.execute.cte import CTE, DatasourceCTE, UnionCTE
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.pairs import ConceptPair, pair_matches_nulls
from trilogy.core.optimizations.base_optimization import MergedCTEMap, OptimizationRule
from trilogy.core.optimizations.identity_group import unique_key
from trilogy.core.optimizations.utils import output_addresses
from trilogy.utility import append_new, assume_unique


def _projects(cte: CTE | UnionCTE) -> CTE | None:
    """The CTE `cte` reads row for row (it may filter it), if it is one."""
    if (
        not isinstance(cte, CTE)
        or isinstance(cte, DatasourceCTE)
        or cte.group_to_grain
        or cte.aggregates_all_rows
        or cte.joins
        or cte.inlined_parents
        or cte.limit is not None
        or cte.condition_placement.qualify is not None
        or len(cte.parent_ctes) != 1
    ):
        return None
    source = cte.parent_ctes[0]
    return source if isinstance(source, CTE) else None


def _keyed_pairs(join: Join, key: set[str], nullable: set[str]) -> bool:
    """`join` is an INNER equality on exactly `key`, a NULL one included."""
    pairs = join.pairs or []
    return (
        join.join_type == JoinType.INNER
        and not join.has_predicate
        and {pair.right.address for pair in pairs} == key
        and all(
            pair.right.address not in nullable
            or pair_matches_nulls(pair, join.modifiers)
            for pair in pairs
        )
    )


def _pairs_with(join: Join, name: str) -> bool:
    return all(
        pair.node.name == name and pair.left.address == pair.right.address
        for pair in join.pairs or []
    )


def _ends(pairs: list[ConceptPair]) -> set[tuple[str, str, str]]:
    return {(p.node.name, p.left.address, p.right.address) for p in pairs}


def _redundant_join(
    joins: list[Join], source: CTE, projection: CTE, key: set[str]
) -> Join | None:
    """The join that pairs `projection` with `source` row to row: one between
    the two, or one of `source` on the keys `projection` is joined on."""
    nullable = {c.address for c in source.nullable_concepts}
    of_source = next((j for j in joins if j.right.name == source.name), None)
    of_projection = next((j for j in joins if j.right.name == projection.name), None)
    if of_source and not _keyed_pairs(of_source, key, nullable):
        of_source = None
    if of_projection and not _keyed_pairs(of_projection, key, nullable):
        of_projection = None
    if of_source and _pairs_with(of_source, projection.name):
        return of_source
    if of_projection and _pairs_with(of_projection, source.name):
        return of_projection
    if (
        of_source
        and of_projection
        and _ends(of_source.pairs or []) == _ends(of_projection.pairs or [])
    ):
        return max(of_source, of_projection, key=joins.index)
    return None


def _carry(projection: CTE, source: CTE, addresses: set[str]) -> None:
    present = output_addresses(projection)
    nullable = {c.address for c in source.nullable_concepts}
    for column in source.output_columns:
        if column.address not in addresses:
            continue
        projection.hidden_concepts.discard(column.address)
        source.hidden_concepts.discard(column.address)
        if column.address in present:
            continue
        append_new(projection.output_columns, column)
        append_new(projection.source.output_concepts, column)
        projection.source_map[column.address] = [source.name]
        projection.source.source_map[column.address] = {source.source}
        if column.address in nullable:
            projection.nullable_concepts.append(column)


def _keeps_rows(cte: CTE, base: CTE) -> bool:
    """No join of `cte` pads the rows it reads off `base`."""
    return cte.base_name == base.name and all(
        isinstance(j, Join) and j.join_type in (JoinType.INNER, JoinType.LEFT_OUTER)
        for j in cte.joins
    )


def _down_to(holder: CTE, source: CTE, key: set[str]) -> list[CTE] | None:
    """The relations from the one that joined `source` on its key up to
    `holder`, each reading the key off the one before."""
    path = [holder]
    while True:
        current = path[0]
        if (
            current.grouping_sets is not None
            or current.limit is not None
            or current.inlined_parents
            or isinstance(current, DatasourceCTE)
            or not key <= output_addresses(current)
        ):
            return None
        own = next(
            (
                j
                for j in current.joins
                if isinstance(j, Join) and j.right.name == source.name
            ),
            None,
        )
        if own is not None:
            nullable = {c.address for c in source.nullable_concepts}
            return path if _keyed_pairs(own, key, nullable) else None
        names = {n for k in key for n in current.source_map.get(k, [])}
        below = next((p for p in current.parent_ctes if {p.name} == names), None)
        if not isinstance(below, CTE) or not _keeps_rows(current, below):
            return None
        path.insert(0, below)


def _source_of(lookup: CTE | UnionCTE) -> CTE | None:
    """The grouping `lookup` is, or reads row for row."""
    if isinstance(lookup, CTE) and lookup.group_to_grain:
        return lookup
    return None if lookup.condition is not None else _projects(lookup)


class DropProjectionJoin(OptimizationRule):
    def optimize(
        self, cte: CTE | UnionCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> tuple[bool, MergedCTEMap | None]:
        if not isinstance(cte, CTE) or cte.semi_join_filters:
            return False, None
        parents = {p.name for p in cte.parent_ctes}
        for projection in cte.parent_ctes:
            source = _projects(projection)
            if (
                source is not None
                and source.name in parents
                and isinstance(projection, CTE)
                and self._drop(cte, source, projection)
            ):
                return True, None
        for join in cte.joins:
            if isinstance(join, Join) and self._drop_lookup(cte, join):
                return True, None
        return False, None

    def _drop_lookup(self, cte: CTE, join: Join) -> bool:
        """Drop a join to a grouping whose columns the rows joined to it can
        carry from where they met it."""
        lookup = join.right
        source = _source_of(lookup)
        holders = {pair.node.name for pair in join.pairs or []}
        holder = next((p for p in cte.parent_ctes if {p.name} == holders), None)
        if (
            source is None
            or not isinstance(lookup, CTE)
            or not isinstance(holder, CTE)
            or not all(isinstance(j, Join) for j in cte.joins)
        ):
            return False
        key = unique_key(source)
        reads = {a for a, names in cte.source_map.items() if lookup.name in names}
        nullable = {c.address for c in holder.nullable_concepts}
        existence = {n for names in cte.existence_source_map.values() for n in names}
        if (
            not key
            or lookup.name in existence
            or not _keyed_pairs(join, key, nullable)
            or not _pairs_with(join, holder.name)
            or any(lookup.source_map.get(a) != [source.name] for a in reads - key)
            and lookup is not source
            or (path := _down_to(holder, source, key)) is None
        ):
            return False
        self.log(f"{cte.name} reads {lookup.name} through {holder.name}")
        below = source
        for step in path:
            # a column the lookup hides has lost its inputs: nothing shown reads it
            _carry(step, below, reads - key - lookup.hidden_concepts)
            below = step
        cte.joins = [j for j in cte.joins if j is not join]
        _read_through(cte, lookup, holder)
        return True

    def _drop(self, cte: CTE, source: CTE, projection: CTE) -> bool:
        joins = [j for j in cte.joins if isinstance(j, Join)]
        key = unique_key(source)
        existence = {n for names in cte.existence_source_map.values() for n in names}
        if key is None or len(joins) != len(cte.joins) or source.name in existence:
            return False
        reads = {a for a, names in cte.source_map.items() if source.name in names}
        carried = output_addresses(projection)
        if (
            any(
                projection.source_map.get(a) != [source.name]
                for a in (reads | key) & carried
            )
            or not key <= carried
        ):
            return False
        redundant = _redundant_join(joins, source, projection, key)
        if redundant is None:
            return False
        self.log(f"{cte.name} reads {source.name} through {projection.name}")
        _carry(projection, source, reads)
        cte.joins = [j for j in cte.joins if j is not redundant]
        _read_through(cte, source, projection)
        return True


def _read_through(cte: CTE, source: CTE, projection: CTE) -> None:
    if cte.base_name == source.name:
        cte.base_name_override = projection.name
        cte.base_alias_override = projection.name
    for join in cte.joins:
        if isinstance(join, Join):
            join.repoint(lambda node: projection if node.name == source.name else node)
    cte.parent_ctes = assume_unique(
        [p for p in cte.parent_ctes if p.name != source.name]
    )
    query = cte.source
    query.datasources = [
        d for d in query.datasources if d.identifier != source.source.identifier
    ]
    if query.base_datasource is source.source:
        query.base_datasource = projection.source
    for address, names in cte.source_map.items():
        if source.name in names:
            kept = [n for n in names if n not in (source.name, projection.name)]
            cte.source_map[address] = [projection.name, *kept]
    for address, sources in query.source_map.items():
        if source.source in sources:
            query.source_map[address] = (sources - {source.source}) | {
                projection.source
            }
