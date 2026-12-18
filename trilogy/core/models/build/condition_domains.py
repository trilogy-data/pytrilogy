"""The domains conditions cover: a domain's cells and cover, partitions,
enum domains and gate values."""

from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

from trilogy.constants import MagicConstants
from trilogy.core.enums import ComparisonOperator, FunctionType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import (
    _build_allowed_map,
    _literal_values,
    decompose_condition,
)
from trilogy.core.models.build.conditions import BoolExpr, BuildComparison
from trilogy.core.models.build.functions import BuildFunction
from trilogy.core.models.core import DataType, EnumType, ValidatedType, ValueRange

TARGET_TYPES = (int, date, float, datetime, bool, str)


# Discrete domains step to a successor; every other ordered domain is dense,
# so no epsilon can stand in for "the next value" (`formal/Trilogy/Sourcing.lean`).
_DISCRETE = (DataType.INTEGER, DataType.BIGINT, DataType.DATE)


_ORDERED = _DISCRETE + (
    DataType.FLOAT,
    DataType.DOUBLE,
    DataType.NUMBER,
    DataType.NUMERIC,
    DataType.DATETIME,
    DataType.TIMESTAMP,
)


_ORDERED_LITERALS = (int, float, Decimal, date)


_ORDER_OPERATORS = (
    ComparisonOperator.LT,
    ComparisonOperator.LTE,
    ComparisonOperator.GT,
    ComparisonOperator.GTE,
)


_CELL_OPERATORS = (
    ComparisonOperator.EQ,
    ComparisonOperator.IS,
    ComparisonOperator.IN,
    ComparisonOperator.NE,
    ComparisonOperator.IS_NOT,
    *_ORDER_OPERATORS,
)


# A domain cell: a literal, an open interval between adjacent literals (None
# is unbounded), or the NULL member. Every comparison against the literals is
# constant on a cell, so evaluating each atom once per cell decides it exactly.
_Cell = tuple[Any, ...]


_NULL_CELL: _Cell = ("null",)


def _gap_nonempty(lo: Any, hi: Any, discrete: bool) -> bool:
    if lo is None or hi is None:
        return True
    if not discrete:
        return lo < hi
    if isinstance(lo, date):
        return lo + timedelta(days=1) < hi
    return math.floor(lo) + 1 < hi


def _domain_cells(base: Any, literals: list[Any]) -> list[_Cell] | None:
    if base == DataType.BOOL:
        return [("point", False), ("point", True)]
    if base not in _ORDERED:
        return None
    if any(
        isinstance(v, bool) or not isinstance(v, _ORDERED_LITERALS) for v in literals
    ):
        return None
    try:
        points = sorted(set(literals))
    except TypeError:
        return None
    discrete = base in _DISCRETE
    bounds: list[Any] = [None, *points, None]
    cells: list[_Cell] = []
    for idx in range(len(bounds) - 1):
        lo, hi = bounds[idx], bounds[idx + 1]
        if _gap_nonempty(lo, hi, discrete):
            cells.append(("gap", lo, hi))
        if hi is not None:
            cells.append(("point", hi))
    return cells


def _compare(op: ComparisonOperator, left: Any, right: Any) -> bool:
    if op in (ComparisonOperator.EQ, ComparisonOperator.IS):
        return left == right
    if op in (ComparisonOperator.NE, ComparisonOperator.IS_NOT):
        return left != right
    if op == ComparisonOperator.LT:
        return left < right
    if op == ComparisonOperator.LTE:
        return left <= right
    if op == ComparisonOperator.GT:
        return left > right
    return left >= right


def _atom_holds(op: ComparisonOperator, value: Any, cell: _Cell) -> bool | None:
    """Kleene-TRUE of ``x <op> value`` on ``cell``; None for an operator the
    cell model does not reason about."""
    if value is None:
        if op == ComparisonOperator.IS:
            return cell == _NULL_CELL
        if op == ComparisonOperator.IS_NOT:
            return cell != _NULL_CELL
        return None
    if op not in _CELL_OPERATORS:
        return None
    if cell == _NULL_CELL:
        return False
    if op == ComparisonOperator.IN:
        return cell[0] == "point" and cell[1] in value
    if cell[0] == "point":
        return _compare(op, cell[1], value)
    # An open gap holds no literal, so it lies wholly below or above `value`.
    lo, hi = cell[1], cell[2]
    if op in (ComparisonOperator.LT, ComparisonOperator.LTE):
        return hi is not None and hi <= value
    if op in (ComparisonOperator.GT, ComparisonOperator.GTE):
        return lo is not None and lo >= value
    return op in (ComparisonOperator.NE, ComparisonOperator.IS_NOT)


def _in_declared_ranges(ranges: tuple[ValueRange, ...], cell: _Cell) -> bool:
    if cell[0] == "point":
        return any(r.contains(cell[1]) for r in ranges)
    lo, hi = cell[1], cell[2]
    return any(
        (r.min is None or (lo is not None and lo >= r.min))
        and (r.max is None or (hi is not None and hi <= r.max))
        for r in ranges
    )


def _cell_literals(group_tuple: list[tuple[ComparisonOperator, Any]]) -> list[Any]:
    out: list[Any] = []
    for _, value in group_tuple:
        if isinstance(value, frozenset):
            out.extend(value)
        elif value is not None:
            out.append(value)
    return out


def _stringified(value: Any) -> Any:
    if isinstance(value, frozenset):
        return frozenset(str(v) for v in value)
    return None if value is None else str(value)


def domain_cover(
    datatype: Any,
    group_tuple: list[tuple[ComparisonOperator, Any]],
    nullable: bool = False,
) -> list[list[bool]] | None:
    """Which of ``group_tuple``'s atoms hold on each cell of ``datatype``'s
    domain (plus NULL when ``nullable``), one row per cell; None when the atoms
    or the type are outside what the cell model can decide."""
    if isinstance(datatype, EnumType):
        # An enum's order is not its values' string order: only equality.
        if any(op in _ORDER_OPERATORS for op, _ in group_tuple):
            return None
        cells: list[_Cell] = [("point", str(v)) for v in datatype.values]
        atoms = [(op, _stringified(v)) for op, v in group_tuple]
    elif isinstance(datatype, DataType) and datatype == DataType.STRING:
        # Unbounded, and SQL collation is not python's string order: equality
        # only, each literal a point and every other string one cell.
        if any(op in _ORDER_OPERATORS for op, _ in group_tuple):
            return None
        strings = set(_cell_literals(group_tuple))
        if not all(isinstance(v, str) for v in strings):
            return None
        cells = [("point", v) for v in sorted(strings)] + [("gap", None, None)]
        atoms = list(group_tuple)
    else:
        base = datatype
        ranges: tuple[ValueRange, ...] = ()
        if isinstance(datatype, ValidatedType):
            if datatype.pattern is not None or not datatype.ranges:
                return None
            base, ranges = datatype.data_type, datatype.ranges
        literals = _cell_literals(group_tuple)
        literals += [b for r in ranges for b in (r.min, r.max) if b is not None]
        domain = _domain_cells(base, literals)
        if domain is None:
            return None
        cells = [c for c in domain if not ranges or _in_declared_ranges(ranges, c)]
        atoms = list(group_tuple)
    if nullable:
        cells.append(_NULL_CELL)
    matrix: list[list[bool]] = []
    for cell in cells:
        row: list[bool] = []
        for op, value in atoms:
            holds = _atom_holds(op, value, cell)
            if holds is None:
                return None
            row.append(holds)
        matrix.append(row)
    return matrix


def domain_hits(
    datatype: Any,
    group_tuple: list[tuple[ComparisonOperator, Any]],
    nullable: bool = False,
) -> list[int] | None:
    """How many of ``group_tuple``'s atoms hold on each cell of the domain."""
    matrix = domain_cover(datatype, group_tuple, nullable)
    return None if matrix is None else [sum(row) for row in matrix]


# An exact-cover search enumerates products of duplicate arms; a family's
# best cover is among the first few, so the search stops here.
MAX_EXACT_COVERS = 64


def exact_covers(matrix: list[list[bool]]) -> list[tuple[int, ...]]:
    """Every set of columns (atoms) that holds exactly once on each row
    (cell): the sub-families that partition the domain."""
    found: list[tuple[int, ...]] = []
    # Bit i of a column's mask: the column holds on row i.
    claims = [
        sum(1 << i for i, r in enumerate(matrix) if r[col])
        for col in range(len(matrix[0]) if matrix else 0)
    ]
    _search_covers(claims, (1 << len(matrix)) - 1, (), found, set())
    return found


def _search_covers(
    claims: list[int],
    open_rows: int,
    chosen: tuple[int, ...],
    found: list[tuple[int, ...]],
    dead: set[int],
) -> None:
    if len(found) >= MAX_EXACT_COVERS:
        return
    if not open_rows:
        found.append(chosen)
        return
    # What a branch finds depends only on its open rows, and every copy of a
    # duplicate arm leaves the same ones: without remembering the rows that
    # found nothing, a family with no cover tries every product of copies.
    if open_rows in dead:
        return
    before = len(found)
    # Branch on the lowest open cell: exactly one column of any cover claims
    # it, so each cover is found once.
    row = open_rows & -open_rows
    for col, claimed in enumerate(claims):
        if claimed & row and not claimed & ~open_rows:
            _search_covers(claims, open_rows & ~claimed, chosen + (col,), found, dead)
    if len(found) == before:
        dead.add(open_rows)


def reduce_expression(
    datatype: Any,
    group_tuple: list[tuple[ComparisonOperator, Any]],
    nullable: bool = False,
) -> bool:
    """True when the disjunction of ``group_tuple`` (``(operator, value)``
    atoms against one concept of type ``datatype``) holds on its whole domain."""
    hits = domain_hits(datatype, group_tuple, nullable)
    return hits is not None and all(hits)


def partitions_domain(
    datatype: Any,
    group_tuple: list[tuple[ComparisonOperator, Any]],
    nullable: bool = False,
) -> bool:
    """True when exactly one atom holds on every value of the domain: the
    atoms' sources union, with no gap and no overlap, into the whole."""
    hits = domain_hits(datatype, group_tuple, nullable)
    return hits is not None and all(h == 1 for h in hits)


# Discriminator address (or canonical address) -> enum values the statement's
# row gate rules out. A per-statement view of the domain: a partition family
# is complete once it covers the values that can still occur.
ExcludedEnumValues = Mapping[str, frozenset[str]]


# The NULL member of a nullable discriminator, listed among a gate's excluded
# values when the gate proves the discriminator non-null.
NULL_MEMBER = "<null>"


_FLIPPED = (
    (ComparisonOperator.LT, ComparisonOperator.GT),
    (ComparisonOperator.LTE, ComparisonOperator.GTE),
    (ComparisonOperator.GT, ComparisonOperator.LT),
    (ComparisonOperator.GTE, ComparisonOperator.LTE),
)


def _flipped(operator: ComparisonOperator) -> ComparisonOperator:
    """``operator`` with its operands swapped: ``10 > x`` is ``x < 10``."""
    return next((b for a, b in _FLIPPED if a == operator), operator)


def gate_allowed_values(conditional: BoolExpr) -> dict[str, set[object]]:
    """Address -> literal values a row gate's EQ/IS/IN atoms allow."""
    return _build_allowed_map(decompose_condition(conditional))


def effective_enum_domain(
    datatype: Any,
    concept: BuildConcept,
    excluded: ExcludedEnumValues | None,
) -> Any:
    """``datatype`` with the values the statement rules out for ``concept``
    removed, so a domain proof runs over what can still occur."""
    if not excluded or not isinstance(datatype, EnumType):
        return datatype
    gone = excluded.get(concept.address) or excluded.get(concept.canonical_address)
    if not gone:
        return datatype
    return EnumType(
        type=datatype.type, values=[v for v in datatype.values if str(v) not in gone]
    )


def conditions_cover_domain(
    grouped: dict[str, tuple[Any, list[tuple[ComparisonOperator, Any]]]],
) -> bool:
    """True when every concept's ``(operator, value)`` atoms span its whole
    domain, i.e. the disjunction of all the atoms is a tautology.

    ``grouped`` maps a concept identity to ``(datatype, atoms)``. Empty input
    proves nothing, so returns False.
    """
    if not grouped:
        return False
    return all(reduce_expression(dt, atoms) for dt, atoms in grouped.values())


def _grouped_atoms(
    conditions: list[BoolExpr],
    excluded: ExcludedEnumValues | None,
) -> dict[str, tuple[Any, bool, list[tuple[ComparisonOperator, Any]]]] | None:
    """Concept -> ``(domain, nullable, atoms)`` for a list of single-atom
    conditions, each atom normalized to ``concept <op> literal`` (a NULL
    literal is None); None when any condition is not such an atom."""
    # Key by address string: concept objects from different datasources may not
    # hash/compare identically even when they represent the same concept.
    grouped: dict[str, tuple[Any, bool, list[tuple[ComparisonOperator, Any]]]] = {}
    for condition in conditions:
        if not isinstance(condition, BuildComparison):
            return None
        operator = condition.operator
        raw_comparison: Any
        if isinstance(condition.left, BuildConcept) and not isinstance(
            condition.right, BuildConcept
        ):
            concept, raw_comparison = condition.left, condition.right
        elif isinstance(condition.right, BuildConcept):
            concept, raw_comparison = condition.right, condition.left
            operator = _flipped(operator)
        else:
            return None

        comparison: Any
        if operator == ComparisonOperator.IN:
            if not isinstance(condition.left, BuildConcept):
                return None
            # `x in S` is a cell atom over S's points; a NULL member matches
            # no row, so a list holding one is not reasoned over
            # (`Cost.null_member_matches_nothing`).
            values = _literal_values(raw_comparison)
            if not values or not all(isinstance(v, TARGET_TYPES) for v in values):
                return None
            comparison = frozenset(values)
        elif raw_comparison is MagicConstants.NULL:
            comparison = None
        elif isinstance(raw_comparison, BuildFunction):
            if raw_comparison.operator != FunctionType.CONSTANT:
                return None
            comparison = raw_comparison.arguments[0]
        else:
            comparison = raw_comparison
        if comparison is not None and not isinstance(
            comparison, (*TARGET_TYPES, frozenset)
        ):
            return None

        gone = (excluded or {}).get(concept.address) or (excluded or {}).get(
            concept.canonical_address, frozenset()
        )
        entry = grouped.setdefault(
            concept.canonical_address,
            (
                effective_enum_domain(concept.datatype, concept, excluded),
                concept.is_nullable and NULL_MEMBER not in gone,
                [],
            ),
        )
        entry[2].append((operator, comparison))
    return grouped


def simplify_conditions(
    conditions: list[BoolExpr],
    excluded: ExcludedEnumValues | None = None,
) -> bool:
    """True when the disjunction of ``conditions`` holds on every row."""
    grouped = _grouped_atoms(conditions, excluded)
    if not grouped:
        return False
    return all(
        reduce_expression(dt, atoms, nullable)
        for dt, nullable, atoms in grouped.values()
    )


def conditions_partition_domain(
    conditions: list[BoolExpr],
    excluded: ExcludedEnumValues | None = None,
) -> bool:
    """True when exactly one of ``conditions`` holds on every row, so sources
    each complete where one of them holds union, with no row missing or
    doubled, into a complete source (`Sourcing.union_perm_of_partition`)."""
    grouped = _grouped_atoms(conditions, excluded)
    return (
        grouped is not None
        and len(grouped) == 1
        and all(
            partitions_domain(dt, atoms, nullable)
            for dt, nullable, atoms in grouped.values()
        )
    )


def conditions_partition_covers(
    conditions: list[BoolExpr],
    excluded: ExcludedEnumValues | None = None,
) -> list[tuple[int, ...]]:
    """Index sets of ``conditions`` that each partition the domain. A family
    with a redundant arm (a materialized copy of one partition) has no
    partition as a whole, but every cover that picks one copy is one."""
    grouped = _grouped_atoms(conditions, excluded)
    if grouped is None or len(grouped) != 1:
        return []
    ((datatype, nullable, atoms),) = grouped.values()
    matrix = domain_cover(datatype, atoms, nullable)
    return exact_covers(matrix) if matrix else []
