"""Read one table once where two CTEs scan it alike.

Two scans of one datasource under one condition, at one grain, ungrouped and
unjoined, read the same rows. The planner names a scan before predicate
pushdown moves a WHERE onto it, so a scan filtered at plan time and one
filtered by pushdown can survive side by side, each projecting the columns
its own consumers read. The second folds into the first, which carries both
projections.

A scan under a condition beside an unconditioned scan of the same table reads
the unconditioned rows and applies its own condition there: the table is read
whole once either way. A grouped scan's HAVING stays on it: only its WHERE
names the rows it reads. A scan whose WHERE tests a set is a plain CTE (its
set feeders are its parents); it rebases the same way and keeps its sets.
"""

from __future__ import annotations

from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BoolExpr
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.execute.cte import CTE, DatasourceCTE, UnionCTE
from trilogy.core.optimizations.base_optimization import MergedCTEMap, OptimizationRule
from trilogy.core.optimizations.collapse_single_parent import (
    renders_grain_matched_aggregate,
)
from trilogy.core.optimizations.utils import repoint_consumers
from trilogy.utility import append_new, assume_unique


def _read(cte: DatasourceCTE, ranked: bool = False) -> tuple | None:
    """What a bare scan reads: one table under one condition. A grouped scan's
    ORDER BY and LIMIT (`ranked`) rank its groups, not the rows it reads."""
    if (
        cte.joins
        or cte.parent_ctes
        or cte.inlined_parents
        or not ranked
        and (cte.limit is not None or cte.order_by)
    ):
        return None
    return (
        cte.datasource.identifier,
        str(cte.condition),
        frozenset(c.address for c in cte.partial_concepts),
        cte.base_name_override,
        cte.base_alias_override,
    )


def _totals_one_row(cte: DatasourceCTE) -> bool:
    """A total over a one-row table renders no GROUP BY, and aggregates all the
    same: a column of that row beside it has none."""
    return not cte.grain.components and renders_grain_matched_aggregate(cte)


def _signature(cte: DatasourceCTE) -> tuple | None:
    read = _read(cte)
    if read is None or cte.group_to_grain or _totals_one_row(cte):
        return None
    return (*read, frozenset(cte.grain.components))


def _inlined_anywhere(name: str, consumers: list[CTE | UnionCTE]) -> bool:
    return any(
        isinstance(c, CTE) and any(p.name == name for p in c.inlined_parents)
        for c in consumers
    )


def _absorb(keep: DatasourceCTE, drop: DatasourceCTE) -> None:
    present = {c.address for c in keep.output_columns}
    for column in drop.output_columns:
        if column.address in present:
            continue
        append_new(keep.output_columns, column)
        keep.source_map.setdefault(column.address, drop.source_map[column.address])
        append_new(keep.source.output_concepts, column)
        if column.address in drop.source.source_map:
            keep.source.source_map.setdefault(
                column.address, drop.source.source_map[column.address]
            )
    nullable = {c.address for c in keep.nullable_concepts}
    keep.nullable_concepts += [
        c for c in drop.nullable_concepts if c.address not in nullable
    ]
    keep.hidden_concepts = keep.hidden_concepts & drop.hidden_concepts


def _group_reads(
    group: CTE, datasource: BuildDatasource | None = None
) -> list[BuildConcept] | None:
    """The table columns `group` reads, when each output is one of them or
    computed from them, directly or through another output (a rowset rename of
    an aggregate folded in); None when one is read another way (a stored
    aggregate bound under another address)."""
    table = datasource or group.datasource  # type: ignore[attr-defined]
    reads = [c for c in table.output_concepts if group.source_map.get(c.address)]
    known = {c.address for c in reads} | {ALL_ROWS_ADDRESS}
    feeders = {p.name for p in group.parent_ctes}
    pending = [
        output
        for output in group.output_columns
        if output.address not in known
        and not feeders & set(group.existence_source_map.get(output.address, ()))
    ]
    while pending:
        computed = [
            o for o in pending if {a.address for a in o.concept_arguments} <= known
        ]
        if not computed:
            return None
        known |= {o.address for o in computed}
        pending = [o for o in pending if o.address not in known]
    return reads


def _condition_reads(
    condition: BoolExpr | None, reads: list[BuildConcept], cte: CTE
) -> bool:
    """Whether `condition` reads only columns in `reads`, or `cte`'s outputs
    computed from them (a rowset's rename of a table column)."""
    if condition is None or any(condition.existence_arguments):
        return False
    names = {c.address for c in reads}
    pending = [c for c in cte.output_columns if c.address not in names]
    while computed := [
        c for c in pending if {a.address for a in c.concept_arguments} <= names
    ]:
        names |= {c.address for c in computed}
        pending = [c for c in pending if c.address not in names]
    return {c.address for c in condition.concept_arguments} <= names


def _rows_for(cte: DatasourceCTE, rows: DatasourceCTE, read: tuple) -> bool | None:
    """True when `rows` reads what `cte` reads; False when it reads the whole
    table `cte` filters; None when `cte` cannot read it."""
    other = _read(rows)
    if other is None or _signature(rows) is None:
        return None
    if other == read:
        return True
    if rows.condition is None and other[:1] + other[2:] == read[:1] + read[2:]:
        return False
    return None


def _expose(rows: DatasourceCTE, reads: list[BuildConcept]) -> None:
    """`rows` outputs each column in `reads`."""
    present = {c.address for c in rows.output_columns}
    nullable = {c.address for c in rows.datasource.nullable_concepts}
    for column in reads:
        rows.hidden_concepts.discard(column.address)
        if column.address in present:
            continue
        present.add(column.address)
        # the table's claim travels with the column, or a filter over it
        # reads as tautological
        if column.address in nullable:
            rows.nullable_concepts.append(column)
        append_new(rows.output_columns, column)
        append_new(rows.source.output_concepts, column)
        rows.source_map[column.address] = [rows.datasource.safe_identifier]
        rows.source.source_map[column.address] = {rows.datasource}


def _rebase(
    group: DatasourceCTE,
    rows: DatasourceCTE,
    reads: list[BuildConcept],
    shared: bool = True,
    having: BoolExpr | None = None,
) -> None:
    """`group` reads the rows `rows` already reads instead of scanning the
    table again. A shared condition stays on `rows`; otherwise `group` applies
    its own over them."""
    _expose(rows, reads)
    # The driver's CTE list holds this object, so it becomes a plain CTE in
    # place rather than being replaced.
    group.__class__ = CTE  # type: ignore[assignment]
    del group.datasource
    group.parent_ctes = assume_unique([rows])
    group.existence_source_map = {}
    if shared:
        group.condition = having
        group.source.condition = having
    group.source.datasources = [rows.source]
    group.source.base_datasource = None
    group.source_map = {c.address: [rows.name] for c in reads}
    group.source.source_map = {c.address: {rows.source} for c in reads}
    group.base_name_override = rows.name
    group.base_alias_override = rows.name


def _set_scan(cte: CTE) -> BuildDatasource | None:
    """The table a plain CTE scans under a WHERE whose only parents are that
    WHERE's set feeders."""
    base = cte.source.base_datasource
    feeders = {n for names in cte.existence_source_map.values() for n in names}
    if (
        type(cte) is not CTE
        or not isinstance(base, BuildDatasource)
        or cte.condition is None
        or not feeders
        or {p.name for p in cte.parent_ctes} != feeders
        or cte.joins
        or cte.inlined_parents
        or cte.limit is not None
        or cte.order_by
        or cte.group_to_grain
        # an override naming the table itself is the scan
        or not _names_table(cte, base)
    ):
        return None
    return base


def _names_table(cte: CTE, table: BuildDatasource) -> bool:
    """Whether `cte`'s base overrides, if any, name `table` itself."""
    return cte.base_name_override in (
        None,
        table.address,
        table.safe_location,
    ) and cte.base_alias_override in (None, table.identifier)


def _rebase_set_scan(
    cte: CTE, base: BuildDatasource, rows: DatasourceCTE, reads: list[BuildConcept]
) -> None:
    """`cte` reads `rows` in place of the table; its sets stay its parents."""
    _expose(rows, reads)
    cte.add_dependency(rows)
    cte.source.datasources = [
        rows.source,
        *(d for d in cte.source.datasources if d is not base),
    ]
    cte.source.base_datasource = None
    for column in base.output_concepts:
        cte.source_map.pop(column.address, None)
        cte.source.source_map.pop(column.address, None)
    for column in reads:
        cte.source_map[column.address] = [rows.name]
        cte.source.source_map[column.address] = {rows.source}
    cte.base_name_override = rows.name
    cte.base_alias_override = rows.name


class MergeTwinScans(OptimizationRule):
    def optimize(
        self, cte: CTE | UnionCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> tuple[bool, MergedCTEMap | None]:
        if cte.name not in inverse_map:
            return False, None
        if isinstance(cte, CTE) and (base := _set_scan(cte)) is not None:
            return self._set_scan_over_rows(cte, base, inverse_map), None
        if not isinstance(cte, DatasourceCTE):
            return False, None
        if cte.group_to_grain:
            return self._group_over_rows(cte, inverse_map)
        if cte.condition is not None and self._filter_over_rows(cte, inverse_map):
            return True, None
        signature = _signature(cte)
        if signature is None or _inlined_anywhere(cte.name, inverse_map[cte.name]):
            return False, None
        # a column computed in the scan (a filter's virtual) has no read to move
        if any(c.address not in cte.source_map for c in cte.output_columns):
            return False, None
        for consumers in inverse_map.values():
            for consumer in consumers:
                for twin in consumer.dependency_nodes():
                    if (
                        twin is cte
                        or not isinstance(twin, DatasourceCTE)
                        or twin.name == cte.name
                        or twin.name not in inverse_map
                        or _signature(twin) != signature
                        or _inlined_anywhere(twin.name, inverse_map[twin.name])
                    ):
                        continue
                    self.log(f"Folding scan {cte.name} into its twin {twin.name}")
                    _absorb(twin, cte)
                    repoint_consumers(cte, twin, inverse_map)
                    return True, {cte.name: twin.name}
        return False, None

    def _group_over_rows(
        self, cte: DatasourceCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> tuple[bool, MergedCTEMap | None]:
        reads = _group_reads(cte)
        placement = cte.condition_placement
        if (
            reads is None
            # a re-sum reads stored partials through its own source map
            or cte.rollup_concepts
            or cte.partial_sources
            # a HAVING reading a set needs the existence wiring the rebase drops
            or placement.qualify is not None
            or (
                placement.having is not None
                and any(placement.having.existence_arguments)
            )
        ):
            return False, None
        return (
            self._rebase_over_twin(cte, reads, inverse_map, True, placement.having),
            None,
        )

    def _set_scan_over_rows(
        self,
        cte: CTE,
        base: BuildDatasource,
        inverse_map: dict[str, list[CTE | UnionCTE]],
    ) -> bool:
        table = _group_reads(cte, base)
        condition = cte.condition
        if table is None or condition is None:
            return False
        used = {c.address for c in condition.row_arguments}
        if not used <= {c.address for c in table} | set(cte.existence_source_map):
            return False
        for output in cte.output_columns:
            used |= {output.address, *(a.address for a in output.concept_arguments)}
        reads = [c for c in table if c.address in used]
        partial = frozenset(c.address for c in cte.partial_concepts)
        for consumers in inverse_map.values():
            for consumer in consumers:
                for rows in consumer.dependency_nodes():
                    if (
                        not isinstance(rows, DatasourceCTE)
                        or rows.name not in inverse_map
                        or rows.condition is not None
                        or _signature(rows) is None
                        or rows.datasource.identifier != base.identifier
                        or not _names_table(rows, base)
                        or frozenset(c.address for c in rows.partial_concepts)
                        != partial
                        or _inlined_anywhere(rows.name, inverse_map[rows.name])
                    ):
                        continue
                    self.log(f"Reading {cte.name} over its twin rows {rows.name}")
                    _rebase_set_scan(cte, base, rows, reads)
                    inverse_map[rows.name].append(cte)
                    return True
        return False

    def _filter_over_rows(
        self, cte: DatasourceCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> bool:
        reads = _group_reads(cte)
        if reads is None or _signature(cte) is None:
            return False
        return self._rebase_over_twin(cte, reads, inverse_map, False)

    def _rebase_over_twin(
        self,
        cte: DatasourceCTE,
        reads: list[BuildConcept],
        inverse_map: dict[str, list[CTE | UnionCTE]],
        allow_shared: bool,
        having: BoolExpr | None = None,
    ) -> bool:
        read = _read(cte, ranked=allow_shared)
        if read is None or _inlined_anywhere(cte.name, inverse_map[cte.name]):
            return False
        where = cte.condition_placement.where if having else cte.condition
        # the rows are named by the WHERE alone; the HAVING stays on `cte`
        read = (read[0], str(where), *read[2:])
        filtered = _condition_reads(where, reads, cte)
        for consumers in inverse_map.values():
            for consumer in consumers:
                for rows in consumer.dependency_nodes():
                    if (
                        rows is cte
                        or not isinstance(rows, DatasourceCTE)
                        or rows.name not in inverse_map
                        or _inlined_anywhere(rows.name, inverse_map[rows.name])
                    ):
                        continue
                    shared = _rows_for(cte, rows, read)
                    if (
                        shared is None
                        or (allow_shared if shared else filtered) is False
                    ):
                        continue
                    self.log(f"Reading {cte.name} over its twin rows {rows.name}")
                    _rebase(cte, rows, reads, shared, having)
                    inverse_map[rows.name].append(cte)
                    return True
        return False
