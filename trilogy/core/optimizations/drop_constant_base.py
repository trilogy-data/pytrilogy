"""Drop a constant row a relation is LEFT joined onto for nothing.

A select's one-row values are joined onto a constant, which keeps the select's
row where they have none:

    C as (select T.n, R.k from (select 1) one left join T on 1=1 left join R on 1=1)

A total (``T``: an aggregate by no key) is one row over any input, so it can be
the base itself. So can a relation INNER joined, or one the WHERE needs a value
of, whatever its rows: a constant row beside them adds nothing.
"""

from __future__ import annotations

from trilogy.core.enums import Derivation, JoinType
from trilogy.core.models.build.condition_null_proofs import (
    concepts_implied_non_null,
    gather_non_null_proofs,
)
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.joins import Join
from trilogy.core.optimizations.base_optimization import MergedCTEMap, OptimizationRule
from trilogy.utility import assume_unique


def _always_has_row(cte: CTE | UnionCTE) -> bool:
    """A total, or a join onto one, that nothing filters."""
    if not isinstance(cte, CTE) or cte.limit is not None or cte.semi_join_filters:
        return False
    placed = cte.condition_placement
    if placed.having is not None or placed.qualify is not None:
        return False
    if cte.aggregates_all_rows:
        return True
    if not cte.render_from_clause:
        return cte.condition is None
    return (
        cte.condition is None
        and not cte.inlined_parents
        and not cte.group_to_grain
        and bool(cte.parent_ctes)
        and _keeps_a_row(cte)
    )


def _keeps_a_row(cte: CTE) -> bool:
    """Its base always has a row and no join drops it, or each side has one."""
    joins = [j for j in cte.joins if isinstance(j, Join) and not j.has_predicate]
    if len(joins) < len(cte.joins):
        return False
    if all(j.join_type == JoinType.LEFT_OUTER for j in joins):
        return any(
            p.name == cte.base_name and _always_has_row(p) for p in cte.parent_ctes
        )
    return not any(j.pairs for j in joins) and all(
        _always_has_row(p) for p in cte.parent_ctes
    )


def _rejected_unmatched(cte: CTE) -> set[str]:
    """The columns `cte`'s WHERE needs a value of: a row lacking one is
    dropped."""
    if cte.condition is None:
        return set()
    read = {
        c.address: c
        for c in [*cte.output_columns, *cte.condition.row_arguments]
        if c.derivation == Derivation.BASIC
    }
    needed: set[str] = set()
    pending = gather_non_null_proofs(cte.condition) - cte.zero_filled
    while pending:
        needed |= pending
        computed = [read[a] for a in pending if a in read and not cte.source_map.get(a)]
        pending = {
            a for c in computed for a in concepts_implied_non_null(c.lineage)
        } - (needed | cte.zero_filled)
    return needed


def _constant_base(cte: CTE) -> CTE | UnionCTE | None:
    """The unfiltered constant `cte` joins everything else onto. One holding a
    value that is not written in place (`count(1)`) is read, so it stays."""
    base = next((p for p in cte.parent_ctes if p.name == cte.base_name), None)
    if (
        not isinstance(base, CTE)
        or base.render_from_clause
        or base.condition is not None
        or base.limit is not None
        or any(c.derivation != Derivation.CONSTANT for c in base.output_columns)
    ):
        return None
    return base


class DropConstantBase(OptimizationRule):
    def optimize(
        self, cte: CTE | UnionCTE, inverse_map: dict[str, list[CTE | UnionCTE]]
    ) -> tuple[bool, MergedCTEMap | None]:
        if not isinstance(cte, CTE) or not cte.joins:
            return False, None
        joins = [j for j in cte.joins if isinstance(j, Join)]
        base = _constant_base(cte)
        if (
            base is None
            or len(joins) != len(cte.joins)
            or any(
                j.join_type not in (JoinType.LEFT_OUTER, JoinType.INNER)
                or j.pairs
                or j.has_predicate
                for j in joins
            )
        ):
            return False, None
        needed = _rejected_unmatched(cte)
        row = next(
            (
                j
                for j in joins
                if j.join_type == JoinType.INNER
                or _always_has_row(j.right)
                or any(cte.source_map.get(a) == [j.right.name] for a in needed)
            ),
            None,
        )
        if row is None or not isinstance(row.right, CTE):
            return False, None
        self.log(f"{cte.name} reads {row.right.name} in place of a constant row")
        _rebase(cte, base, row.right, [j for j in joins if j is not row])
        return True, None


def _rebase(cte: CTE, base: CTE | UnionCTE, row: CTE, joins: list[Join]) -> None:
    for join in joins:
        join.repoint(lambda node: row if node.name == base.name else node)
    cte.joins = [*joins]
    cte.parent_ctes = assume_unique([p for p in cte.parent_ctes if p.name != base.name])
    cte.base_name_override = row.name
    cte.base_alias_override = row.name
    source = cte.source
    source.datasources = [
        d for d in source.datasources if d.identifier != base.source.identifier
    ]
    source.base_datasource = row.source
    for address, names in list(cte.source_map.items()):
        cte.source_map[address] = [n for n in names if n != base.name]
    for address, sources in source.source_map.items():
        source.source_map[address] = sources - {base.source}
    # its row is there: a count on it is never padded
    held = {c.address for c in row.output_columns}
    nullable = {c.address for c in row.nullable_concepts}
    cte.nullable_concepts = assume_unique(
        [
            c
            for c in cte.nullable_concepts
            if c.address not in held or c.address in nullable
        ]
    )
    cte.zero_filled = cte.zero_filled - held
