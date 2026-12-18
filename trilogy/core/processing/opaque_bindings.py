"""Which of a source's columns can hold a value on a row a join padded."""

from __future__ import annotations

from trilogy.core.models.build.condition_null_proofs import concepts_implied_non_null
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.models.datasource.columns import RawColumnExpr
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.datasource import QueryDatasource

ProofSource = CTE | UnionCTE | BuildDatasource | QueryDatasource


def _scan_opaque_bindings(
    ds: ProofSource | None, out: set[str], seen: set[int]
) -> None:
    if ds is None or id(ds) in seen:
        return
    seen.add(id(ds))
    if isinstance(ds, BuildDatasource):
        for col in ds.columns:
            alias = col.alias
            if isinstance(alias, RawColumnExpr) or (
                isinstance(alias, BuildFunction)
                and not concepts_implied_non_null(alias)
            ):
                out.add(col.concept.address)
    elif isinstance(ds, QueryDatasource):
        for child in ds.datasources:
            _scan_opaque_bindings(child, out, seen)
        _scan_opaque_bindings(ds.base_datasource, out, seen)
    else:
        _scan_opaque_bindings(ds.source, out, seen)


def opaque_binding_addresses(source: ProofSource | None) -> set[str]:
    """Addresses whose datasource column binding can be non-null even on a
    join's NULL-padded (unmatched) rows.

    A plain column is NULL-padded when its row is unmatched, so a non-null
    proof on it genuinely forces that side present. A ``RawColumnExpr``
    (opaque SQL such as ``CASE WHEN <rightcol> IS NOT NULL THEN True ELSE
    False END``) or a null-opaque function can yield a non-null value for an
    unmatched row, so proving such a concept non-null proves nothing about
    the join and must never force a stricter type: a ``flag = false``
    predicate over such a CASE is satisfied by exactly the unmatched rows."""
    out: set[str] = set()
    _scan_opaque_bindings(source, out, set())
    return out
