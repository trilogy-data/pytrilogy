from __future__ import annotations

import math
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal
from enum import Enum
from typing import Any

from trilogy.constants import MagicConstants
from trilogy.core.enums import (
    GROUP_STRICT_AGGREGATES,
    NULL_STRICT_FUNCTIONS,
    BooleanOperator,
    ComparisonOperator,
    DatePart,
    Derivation,
    FunctionClass,
    FunctionType,
)
from trilogy.core.models.build import (
    BoolExpr,
    BuildAggregateWrapper,
    BuildBetween,
    BuildCaseElse,
    BuildCaseWhen,
    BuildComparison,
    BuildConcept,
    BuildConceptArgs,
    BuildConditional,
    BuildDatasource,
    BuildFilterItem,
    BuildFunction,
    BuildParenthetical,
    BuildSubselectComparison,
    BuildWhereClause,
    BuildWindowItem,
    is_grain_pinned,
)
from trilogy.core.models.core import (
    ArrayType,
    DataType,
    EnumType,
    ListWrapper,
    MapType,
    MapWrapper,
    NumericType,
    TraitDataType,
    TupleWrapper,
    ValidatedType,
    ValueRange,
)
from trilogy.core.models.datasource import RawColumnExpr
from trilogy.core.models.execute import CTE, QueryDatasource, UnionCTE

ProofSource = CTE | UnionCTE | BuildDatasource | QueryDatasource

AGGREGATE_TYPES = (BuildAggregateWrapper,)
SUBSELECT_TYPES = (BuildSubselectComparison,)
COMPARISON_TYPES = (BuildComparison,)
FUNCTION_TYPES = (BuildFunction,)
PARENTHETICAL_TYPES = (BuildParenthetical,)
CONDITIONAL_TYPES = (BuildConditional,)
CONCEPT_TYPES = (BuildConcept,)
BETWEEN_TYPES = (BuildBetween,)
WINDOW_TYPES = (BuildWindowItem,)

CONDITION_TYPES = (
    BuildSubselectComparison,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildBetween,
)

# Operators whose result is NULL (and therefore not TRUE) when either operand is
# NULL: in an AND chain, both sides' concept references must be non-null in
# surviving rows. (Tuple, not set, since ComparisonOperator overrides __eq__
# without __hash__.) Membership is not one: `in`/`not in` match by identity
# and never yield NULL (see ``membership_proves_non_null``).
NULL_PROPAGATING_OPS: tuple[ComparisonOperator, ...] = (
    ComparisonOperator.EQ,
    ComparisonOperator.NE,
    ComparisonOperator.LT,
    ComparisonOperator.GT,
    ComparisonOperator.LTE,
    ComparisonOperator.GTE,
    ComparisonOperator.LIKE,
    ComparisonOperator.ILIKE,
    ComparisonOperator.NOT_LIKE,
    ComparisonOperator.NOT_ILIKE,
    ComparisonOperator.CONTAINS,
)

TARGET_TYPES = (int, date, float, datetime, bool, str)
REDUCABLE_TYPES = (int, float, date, bool, datetime, str, BuildFunction)


def _is_tautology(node: BuildComparison) -> bool:
    """True for comparisons that always evaluate to true (e.g. True IS True)."""
    return (
        node.left == node.right
        and isinstance(node.left, bool)
        and node.operator in (ComparisonOperator.EQ, ComparisonOperator.IS)
    )


def _unwrap_condition_boolean_wrapper(
    conditional: BuildComparison,
) -> BoolExpr | BuildSubselectComparison:
    """Collapse redundant wrappers like ``(<condition>) = True``.

    The parser can wrap parenthesized boolean expressions in an equality-to-True
    comparison when materializing a WHERE clause. Downstream routing logic treats
    conditions atomically, so normalize that form back to the original condition.
    """
    if conditional.operator not in (ComparisonOperator.EQ, ComparisonOperator.IS):
        return conditional

    if conditional.right is True and isinstance(conditional.left, CONDITION_TYPES):
        return flatten_conditions(conditional.left)
    if conditional.left is True and isinstance(conditional.right, CONDITION_TYPES):
        return flatten_conditions(conditional.right)
    return conditional


def flatten_conditions(
    conditional: BoolExpr,
) -> BoolExpr:
    """Simplify a condition tree.

    - Unwraps parentheticals around leaf comparisons/subselects (not around
      conditionals, where parens may enforce OR-vs-AND precedence).
    - Drops tautologies (e.g. True IS True) from AND chains.
    """
    if isinstance(conditional, BuildParenthetical) and isinstance(
        conditional.content,
        (BuildComparison, BuildSubselectComparison, BuildParenthetical),
    ):
        return flatten_conditions(conditional.content)
    if isinstance(conditional, BuildComparison):
        unwrapped = _unwrap_condition_boolean_wrapper(conditional)
        if unwrapped is not conditional:
            return unwrapped
    if isinstance(conditional, BuildConditional):
        left = conditional.left
        right = conditional.right
        new_left = (
            flatten_conditions(left) if isinstance(left, CONDITION_TYPES) else left
        )
        new_right = (
            flatten_conditions(right) if isinstance(right, CONDITION_TYPES) else right
        )
        # Drop tautologies from AND chains
        if conditional.operator == BooleanOperator.AND:
            left_taut = isinstance(new_left, BuildComparison) and _is_tautology(
                new_left
            )
            right_taut = isinstance(new_right, BuildComparison) and _is_tautology(
                new_right
            )
            if left_taut and right_taut:
                assert isinstance(new_left, BuildComparison)
                return new_left  # both trivial, return either
            if left_taut:
                return new_right if isinstance(new_right, CONDITION_TYPES) else conditional  # type: ignore
            if right_taut:
                return new_left if isinstance(new_left, CONDITION_TYPES) else conditional  # type: ignore
        if new_left is not left or new_right is not right:
            return BuildConditional(
                left=new_left, right=new_right, operator=conditional.operator
            )
    return conditional


def is_scalar_condition(
    element: (
        str
        | float
        | date
        | datetime
        | list[Any]
        | BuildConcept
        | BuildWindowItem
        | BuildFilterItem
        | BoolExpr
        | BuildFunction
        | BuildAggregateWrapper
        | BuildCaseWhen
        | BuildCaseElse
        | BuildSubselectComparison
        | MagicConstants
        | TraitDataType
        | DataType
        | MapWrapper[Any, Any]
        | ArrayType
        | MapType
        | NumericType
        | DatePart
        | ListWrapper[Any]
        | TupleWrapper[Any]
    ),
    materialized: set[str] | None = None,
) -> bool:
    if isinstance(element, PARENTHETICAL_TYPES):
        return is_scalar_condition(element.content, materialized)
    elif isinstance(element, SUBSELECT_TYPES):
        # A membership is placed by its left operand (the set is sourced
        # separately); an aggregate left (`grouping(a) in (0,1)`) must reach HAVING.
        return is_scalar_condition(element.left, materialized)
    elif isinstance(element, COMPARISON_TYPES):
        return is_scalar_condition(element.left, materialized) and is_scalar_condition(
            element.right, materialized
        )
    elif isinstance(element, BETWEEN_TYPES):
        return (
            is_scalar_condition(element.left, materialized)
            and is_scalar_condition(element.low, materialized)
            and is_scalar_condition(element.high, materialized)
        )
    elif isinstance(element, FUNCTION_TYPES):
        if element.operator in FunctionClass.AGGREGATE_FUNCTIONS.value:
            return False
        return all(is_scalar_condition(x, materialized) for x in element.arguments)
    elif isinstance(element, CONCEPT_TYPES):
        if materialized and element.address in materialized:
            return True
        # Recurse into the lineage so an aggregate wrapped behind a concept
        # name (directly, in an expression, or in a boolean) is seen and
        # routed to HAVING rather than inlined in WHERE.
        if element.lineage and isinstance(
            element.lineage,
            AGGREGATE_TYPES + FUNCTION_TYPES + CONDITION_TYPES,
        ):
            return is_scalar_condition(element.lineage, materialized)
        return True
    elif isinstance(element, AGGREGATE_TYPES):
        return is_scalar_condition(element.function, materialized)
    elif isinstance(element, CONDITIONAL_TYPES):
        return is_scalar_condition(element.left, materialized) and is_scalar_condition(
            element.right, materialized
        )
    elif isinstance(element, (BuildCaseWhen,)):
        return is_scalar_condition(
            element.comparison, materialized
        ) and is_scalar_condition(element.expr, materialized)
    elif isinstance(element, (BuildCaseElse,)):
        return is_scalar_condition(element.expr, materialized)
    elif isinstance(element, MagicConstants):
        return True
    return True


def gather_windows(
    element: Any, materialized: set[str] | None = None
) -> list[BuildWindowItem]:
    """Every window function that ``element`` must emit: it appears in the tree
    and is not already a materialized column. A materialized window concept is
    a plain column reference; an inline one must lower to QUALIFY since SQL
    forbids windows in WHERE/HAVING. Windows nested inside arithmetic/case
    wrappers are reached too."""
    if isinstance(element, WINDOW_TYPES):
        return [element]
    elif isinstance(element, PARENTHETICAL_TYPES):
        return gather_windows(element.content, materialized)
    elif isinstance(element, COMPARISON_TYPES):
        return gather_windows(element.left, materialized) + gather_windows(
            element.right, materialized
        )
    elif isinstance(element, BETWEEN_TYPES):
        return (
            gather_windows(element.left, materialized)
            + gather_windows(element.low, materialized)
            + gather_windows(element.high, materialized)
        )
    elif isinstance(element, CONDITIONAL_TYPES):
        return gather_windows(element.left, materialized) + gather_windows(
            element.right, materialized
        )
    elif isinstance(element, FUNCTION_TYPES):
        return [w for x in element.arguments for w in gather_windows(x, materialized)]
    elif isinstance(element, AGGREGATE_TYPES):
        return gather_windows(element.function, materialized)
    elif isinstance(element, (BuildCaseWhen,)):
        return gather_windows(element.comparison, materialized) + gather_windows(
            element.expr, materialized
        )
    elif isinstance(element, (BuildCaseElse,)):
        return gather_windows(element.expr, materialized)
    elif isinstance(element, CONCEPT_TYPES):
        if materialized and element.address in materialized:
            return []
        if element.lineage is not None:
            return gather_windows(element.lineage, materialized)
        return []
    return []


def contains_window(element: Any, materialized: set[str] | None = None) -> bool:
    """True when ``element`` must emit a window function. See ``gather_windows``."""
    return bool(gather_windows(element, materialized))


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


def references_any_concept(element: Any, addresses: set[str]) -> bool:
    """True when the condition directly references any of the given addresses."""
    if not addresses:
        return False
    if isinstance(element, BuildConcept):
        return element.address in addresses
    if isinstance(element, BuildConceptArgs):
        return any(arg.address in addresses for arg in element.concept_arguments)
    return False


def membership_set_addresses(condition: object) -> set[str]:
    """The columns of the sets ``condition`` tests membership in. A literal
    list (``max(x) by k in (7, 1)``, existence ``[()]``) is no set: it reads
    none, and is decided as a comparison is."""
    if not isinstance(condition, BuildConceptArgs):
        return set()
    return {c.address for group in condition.existence_arguments for c in group}


def decompose_condition(
    conditional: BoolExpr,
) -> list[BuildSubselectComparison | BoolExpr]:
    chunks: list[BuildSubselectComparison | BoolExpr] = []
    # `(a and b) and c` is three atoms, as `a and b and c` is; any other
    # parenthetical is one atom, kept as written
    while (
        isinstance(conditional, BuildParenthetical)
        and isinstance(conditional.content, BuildConditional)
        and conditional.content.operator == BooleanOperator.AND
    ):
        conditional = conditional.content
    if not isinstance(conditional, BuildConditional):
        return [conditional]
    if conditional.operator == BooleanOperator.AND:
        if not (
            isinstance(conditional.left, CONDITION_TYPES)
            and isinstance(
                conditional.right,
                CONDITION_TYPES,
            )
        ):
            chunks.append(conditional)
        else:
            for val in [conditional.left, conditional.right]:
                if isinstance(val, (BuildConditional, BuildParenthetical)):
                    chunks.extend(decompose_condition(val))
                else:
                    chunks.append(val)
    else:
        chunks.append(conditional)
    return chunks


def condition_implies_with_extras(
    query: BoolExpr,
    required: BoolExpr,
) -> tuple[bool, list[BoolExpr]]:
    """If required is a subset of query, returns (True, atoms in query not in required).
    Otherwise returns (False, [])."""
    query_atoms = decompose_condition(query)
    required_atoms = decompose_condition(required)
    if not all(_atom_implied(query_atoms, atom) for atom in required_atoms):
        return False, []
    return True, [atom for atom in query_atoms if atom not in required_atoms]


def condition_implies(
    query: BoolExpr,
    required: BoolExpr,
) -> bool:
    """True if every AND-atom of required appears in query's AND-atoms, or is
    a value pin some query atom pins within (`_pinned_values`)."""
    implied, _ = condition_implies_with_extras(query, required)
    return implied


def _atom_implied(query_atoms: list[BoolExpr], required: BoolExpr) -> bool:
    """`Cost.value_set_implies`: `x = 'a'` implies `x in ('a', 'b')`."""
    if required in query_atoms:
        return True
    pinned = _pinned_values(required)
    if pinned is None:
        return False
    address, allowed = pinned
    return any(
        (held := _pinned_values(atom)) is not None
        and held[0] == address
        and held[1] <= allowed
        for atom in query_atoms
    )


def _pinned_values(atom: object) -> tuple[str, frozenset[object]] | None:
    """The column an atom pins and the literals it allows: `x = a`,
    `x in (...)`, or a disjunction of those over one column
    (`Cost.disjunction_is_union`). A NULL literal matches no row, so a list
    holding one is not reasoned over (`Cost.null_member_matches_nothing`)."""
    if isinstance(atom, BuildParenthetical):
        return _pinned_values(atom.content)
    if isinstance(atom, BuildConditional) and atom.operator == BooleanOperator.OR:
        left, right = _pinned_values(atom.left), _pinned_values(atom.right)
        if left is None or right is None or left[0] != right[0]:
            return None
        return left[0], left[1] | right[1]
    if not isinstance(atom, BuildComparison):
        return None
    if atom.operator == ComparisonOperator.IN and isinstance(atom.left, BuildConcept):
        concept, literal = atom.left, atom.right
    elif atom.operator != ComparisonOperator.EQ:
        return None
    elif isinstance(atom.left, BuildConcept):
        concept, literal = atom.left, atom.right
    elif isinstance(atom.right, BuildConcept):
        concept, literal = atom.right, atom.left
    else:
        return None
    values = _literal_values(literal)
    if not values or any(is_null_literal(v) for v in values):
        return None
    return concept.address, frozenset(values)


# Only genuine literals have an enumerable allowed-value set. Anything else
# (a concept, or an expression node like BuildFunction) is not reasoned over.
_LITERAL_TYPES = (str, bytes, bool, int, float, Decimal, date, timedelta, Enum)


def _literal_values(value: object) -> set[object] | None:
    # `x in ('A')` holds a parenthesized literal, not a one-element tuple.
    while isinstance(value, BuildParenthetical):
        value = value.content
    if isinstance(value, (TupleWrapper, ListWrapper, tuple, list, set)):
        if all(isinstance(v, _LITERAL_TYPES) for v in value):
            return set(value)
        return None
    if isinstance(value, _LITERAL_TYPES):
        return {value}
    return None


def _build_allowed_map(
    atoms: list[BoolExpr],
) -> dict[str, set[object]]:
    result: dict[str, set[object]] = {}
    for atom in atoms:
        if not isinstance(atom, BuildComparison):
            continue
        if atom.operator not in (
            ComparisonOperator.EQ,
            ComparisonOperator.IS,
            ComparisonOperator.IN,
        ):
            continue
        if isinstance(atom.left, BuildConcept) and not isinstance(
            atom.right, BuildConcept
        ):
            values = _literal_values(atom.right)
            if values is not None:
                result[atom.left.address] = values
        elif isinstance(atom.right, BuildConcept) and not isinstance(
            atom.left, BuildConcept
        ):
            values = _literal_values(atom.left)
            if values is not None:
                result[atom.right.address] = values
    return result


def conditions_mutually_exclusive(
    a: BoolExpr,
    b: BoolExpr,
) -> bool:
    """True if a and b cannot both be satisfied by allowed values for the same concept."""
    a_allowed = _build_allowed_map(decompose_condition(a))
    b_allowed = _build_allowed_map(decompose_condition(b))
    return any(
        addr in b_allowed and values.isdisjoint(b_allowed[addr])
        for addr, values in a_allowed.items()
    )


def condition_value_implies(
    constraint: BoolExpr,
    candidate: BoolExpr,
) -> bool:
    """True if ``constraint`` value-wise guarantees ``candidate`` is true.

    Every per-column allowed value-set from ``constraint`` must be a subset
    of ``candidate``'s allowed set for the same column, AND every atom of
    ``candidate`` must be a literal EQ/IS/IN against a concept (so its allowed
    set is computable). Mixed/unsupported operators return False.

    A partial datasource's ``complete where k = 'a'`` value-implies a pushed
    predicate ``k in ('a', 'b')``, which is tautological on that branch.
    """
    cand_atoms = decompose_condition(candidate)
    if not cand_atoms:
        return False
    cand_allowed = _build_allowed_map(cand_atoms)
    for atom in cand_atoms:
        if not isinstance(atom, BuildComparison):
            return False
        left = atom.left
        right = atom.right
        if isinstance(left, BuildConcept) and not isinstance(right, BuildConcept):
            target_addr = left.address
        elif isinstance(right, BuildConcept) and not isinstance(left, BuildConcept):
            target_addr = right.address
        else:
            return False
        if target_addr not in cand_allowed:
            return False
    constraint_allowed = _build_allowed_map(decompose_condition(constraint))
    for addr, cand_values in cand_allowed.items():
        constraint_values = constraint_allowed.get(addr)
        if constraint_values is None:
            return False
        if not constraint_values.issubset(cand_values):
            return False
    return True


def condition_required_addresses(
    condition: BoolExpr,
) -> set[str]:
    """Canonical addresses of the non-constant row concepts a condition references."""
    return {
        c.canonical_address
        for c in condition.row_arguments
        if c.derivation != Derivation.CONSTANT
    }


def and_optional(existing: BoolExpr | None, new: BoolExpr) -> BoolExpr:
    """AND `new` onto a condition that may not be there yet. The two-operand
    case of `combine_condition_atoms`, typed so the result is never None."""
    if existing is None:
        return new
    return BuildConditional(left=existing, operator=BooleanOperator.AND, right=new)


def combine_condition_atoms(
    atoms: list[BoolExpr],
) -> BoolExpr | None:
    """AND-combine atoms into a single left-associative condition (None if empty).

    Builds ``BuildConditional`` directly rather than via ``+`` so a bare boolean
    ``BuildConcept`` atom (a valid predicate, but not a ``BoolExpr``) combines
    cleanly instead of tripping ``BoolExpr.__add__``.
    """
    if not atoms:
        return None
    result: BoolExpr = atoms[0]
    for atom in atoms[1:]:
        result = BuildConditional(left=result, operator=BooleanOperator.AND, right=atom)
    return result


def where_of(atoms: Iterable[BoolExpr]) -> BuildWhereClause | None:
    """AND-combine condition atoms into one where clause (None if empty)."""
    combined = combine_condition_atoms(list(atoms))
    return BuildWhereClause(conditional=combined) if combined is not None else None


def combine_where_clauses(
    clauses: list[BuildWhereClause],
) -> BuildWhereClause | None:
    """AND-combine whole where clauses into one (None if empty)."""
    return where_of(clause.conditional for clause in clauses)


def split_where(
    conditions: BuildWhereClause | None, matches: Callable[[BoolExpr], bool]
) -> tuple[BuildWhereClause | None, BuildWhereClause | None]:
    """(the atoms `matches` rejects, the ones it accepts), each as a clause."""
    if conditions is None:
        return None, None
    atoms = decompose_condition(conditions.conditional)
    return (
        where_of(a for a in atoms if not matches(a)),
        where_of(a for a in atoms if matches(a)),
    )


def merge_conditions_and_dedup(
    conditions: BoolExpr,
    preexisting: BoolExpr,
) -> BoolExpr:
    """AND-merge two conditions, deduplicating atoms from `conditions` already in `preexisting`.

    Returns `preexisting` unchanged when every atom of `conditions` is already present,
    preserving object identity so equality checks in validate_stack remain intact.

    Atoms within `conditions` are deduped against each other too, so a
    pre-doubled input (`H AND H`) collapses to a single copy.
    """
    preexisting_atoms = decompose_condition(preexisting)
    seen = list(preexisting_atoms)
    new_atoms: list[BoolExpr] = []
    for a in decompose_condition(conditions):
        if a not in seen:
            seen.append(a)
            new_atoms.append(a)
    if not new_atoms:
        return preexisting
    return combine_condition_atoms(preexisting_atoms + new_atoms)  # type: ignore[return-value]


def strip_condition_atoms(
    query: BoolExpr,
    to_strip: BoolExpr,
) -> BoolExpr | None:
    """Remove atoms present in to_strip from query's AND-tree. Returns None if all atoms removed."""
    strip_atoms = decompose_condition(to_strip)
    return combine_condition_atoms(
        [a for a in decompose_condition(query) if a not in strip_atoms]
    )


def merge_conditions(
    conditions: list[BoolExpr],
    excluded: ExcludedEnumValues | None = None,
) -> BoolExpr | None:
    """Merge a list of OR'd conditions into a minimal equivalent.

    Keeps atoms common to all conditions, then drops per-concept varying atoms
    that are provably complete (cover all enum values or the full
    numeric/date/bool range via simplify_conditions). Returns None if the merged
    result is unconditional. If varying atoms cannot be proven complete, returns
    the first condition unchanged.

    Example: [k='x' AND status='a', k='x' AND status='b'] where status has only
    values {'a','b'} returns k='x'.
    """
    if not conditions:
        return None
    if len(conditions) == 1:
        return conditions[0]

    per_atoms = [decompose_condition(c) for c in conditions]
    common = [a for a in per_atoms[0] if all(a in atoms for atoms in per_atoms[1:])]
    all_varying = [a for atoms in per_atoms for a in atoms if a not in common]

    if not all_varying:
        return combine_condition_atoms(common)

    if not simplify_conditions(all_varying, excluded):
        return conditions[0]

    return combine_condition_atoms(common)


def filter_union_children(
    non_partial_map: dict[str, BuildWhereClause | None],
    query_condition: BoolExpr,
) -> dict[str, BoolExpr | None]:
    """Filter union datasource children based on query conditions.

    Takes a mapping of child ID to non_partial_for clause and the query condition.
    Returns a mapping of kept child IDs to injected condition (None = no extra
    filter needed).

    Children whose non_partial_for is mutually exclusive with the query are dropped.
    Children whose non_partial_for is implied by the query have redundant atoms stripped.
    Falls back to all children (with full condition) if filtering would drop everything.
    """
    kept: dict[
        str,
        BoolExpr | None,
    ] = {}
    for child_id, non_partial_for in non_partial_map.items():
        if not non_partial_for:
            kept[child_id] = query_condition
            continue
        npf = non_partial_for.conditional
        if conditions_mutually_exclusive(query_condition, npf):
            continue
        if condition_implies(query_condition, npf):
            kept[child_id] = strip_condition_atoms(query_condition, npf)
        else:
            kept[child_id] = query_condition
    if not kept:
        return {child_id: query_condition for child_id in non_partial_map}
    return kept


def is_null_literal(value: object) -> bool:
    return value is None or value is MagicConstants.NULL


def null_test(atom: object) -> tuple[BuildConcept, bool] | None:
    """For a plain ``X IS NULL`` or ``X IS NOT NULL`` (either operand order):
    X, and whether the atom asks for NULL."""
    if (
        not isinstance(atom, BuildComparison)
        or isinstance(atom, BuildSubselectComparison)
        or atom.operator not in (ComparisonOperator.IS, ComparisonOperator.IS_NOT)
    ):
        return None
    wants_null = atom.operator == ComparisonOperator.IS
    if isinstance(atom.left, BuildConcept) and is_null_literal(atom.right):
        return atom.left, wants_null
    if isinstance(atom.right, BuildConcept) and is_null_literal(atom.left):
        return atom.right, wants_null
    return None


def not_null_concept(atom: object) -> BuildConcept | None:
    """X of a plain ``X IS NOT NULL``."""
    test = null_test(atom)
    return test[0] if test is not None and not test[1] else None


def is_null_concept(atom: object) -> BuildConcept | None:
    """X of a plain ``X IS NULL``."""
    test = null_test(atom)
    return test[0] if test is not None and test[1] else None


def concepts_implied_non_null(value: object, per_group: bool = False) -> set[str]:
    """Concepts whose individual non-nullness is implied when ``value`` evaluates non-null.

    Descends only into ``NULL_STRICT_FUNCTIONS``: any other function
    (``COALESCE``, ``concat``, an aggregate) can produce a non-null result
    from a NULL argument, so descending past it would over-claim.
    ``per_group`` also descends into ``GROUP_STRICT_AGGREGATES``, for a caller
    asking about a group whose every row is NULL (a padded one).
    """
    if isinstance(value, BuildConcept):
        # a padded COUNT reads 0, never NULL (see `_zero_default_proves`)
        return set() if value.zero_on_empty else {value.address}
    if isinstance(value, BuildParenthetical):
        return concepts_implied_non_null(value.content, per_group)
    if isinstance(value, BuildAggregateWrapper):
        return concepts_implied_non_null(value.function, per_group)
    if isinstance(value, BuildFunction):
        if value.operator not in NULL_STRICT_FUNCTIONS and not (
            per_group and value.operator in GROUP_STRICT_AGGREGATES
        ):
            return set()
        addresses: set[str] = set()
        for arg in _strict_arguments(value):
            addresses |= concepts_implied_non_null(arg, per_group)
        return addresses
    return set()


def _strict_arguments(value: BuildFunction) -> Sequence[object]:
    """A pinned value is its expression evaluated on the select's row: its
    anchors say where, and a row padded on one still evaluates it (`grain_pin`)."""
    if is_grain_pinned(value):
        return value.arguments[:1]
    return value.arguments


def _non_null_or_disjuncts(
    atom: BoolExpr,
) -> list[BoolExpr]:
    if isinstance(atom, BuildParenthetical):
        return _non_null_or_disjuncts(atom.content)  # type: ignore[arg-type]
    if isinstance(atom, BuildConditional) and atom.operator == BooleanOperator.OR:
        return _non_null_or_disjuncts(atom.left) + _non_null_or_disjuncts(  # type: ignore[arg-type]
            atom.right  # type: ignore[arg-type]
        )
    return [atom]


def _flip_op(op: ComparisonOperator) -> ComparisonOperator | None:
    """Mirror an asymmetric comparator so ``X <op> Y`` becomes ``Y <op'> X``.
    Symmetric comparators (``=``/``!=``) mirror to themselves. Returns
    ``None`` for operators we don't flip (``IN``, ``LIKE``, etc.)."""
    if op == ComparisonOperator.LT:
        return ComparisonOperator.GT
    if op == ComparisonOperator.GT:
        return ComparisonOperator.LT
    if op == ComparisonOperator.LTE:
        return ComparisonOperator.GTE
    if op == ComparisonOperator.GTE:
        return ComparisonOperator.LTE
    if op == ComparisonOperator.EQ:
        return ComparisonOperator.EQ
    if op == ComparisonOperator.NE:
        return ComparisonOperator.NE
    return None


def _literal_value(value: object) -> object | None:
    """Return the Python literal carried by ``value``, unwrapping parens.

    ``None`` is returned for anything that isn't a concrete literal (concepts,
    functions, the NULL sentinel, etc.); callers use that as "can't fold"."""
    while isinstance(value, BuildParenthetical):
        value = value.content  # type: ignore[assignment]
    if is_null_literal(value):
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float, str, date, datetime)):
        return value
    if isinstance(value, (ListWrapper, TupleWrapper)):
        members: list[object] = []
        for item in value:
            literal = _literal_value(item)
            if literal is None:
                return None
            members.append(literal)
        return tuple(members)
    return None


def _eval_literal_comparison(
    left: object, op: ComparisonOperator, right: object
) -> bool | None:
    """Statically evaluate a literal ``<op>`` comparison, or ``None`` if the
    operator isn't one we fold or the types don't compare cleanly."""
    try:
        if op == ComparisonOperator.EQ or op == ComparisonOperator.IS:
            return left == right
        if op == ComparisonOperator.NE:
            return left != right
        if op == ComparisonOperator.LT:
            return left < right  # type: ignore[operator]
        if op == ComparisonOperator.GT:
            return left > right  # type: ignore[operator]
        if op == ComparisonOperator.LTE:
            return left <= right  # type: ignore[operator]
        if op == ComparisonOperator.GTE:
            return left >= right  # type: ignore[operator]
        if op == ComparisonOperator.IN:
            if isinstance(right, tuple):
                return left in right
            return None
        if op == ComparisonOperator.NOT_IN:
            if isinstance(right, tuple):
                return left not in right
            return None
    except TypeError:
        return None
    return None


def _coalesce_primary_proves_non_null(
    maybe_coalesce: object, op: ComparisonOperator, rhs: object
) -> set[str]:
    """``coalesce(PRIMARY, default1, default2, ...) <op> rhs``: when every
    default is a literal that statically fails ``<op> rhs`` (and ``rhs`` is
    itself a literal), the surviving rows can't have come from a default
    branch, so the coalesce fell on ``PRIMARY``, proving PRIMARY's concepts
    non-null.

    Returns the implied non-null set, or empty when the pattern doesn't apply
    (LHS isn't a coalesce, any default is a non-literal, any default survives
    the comparison, or the comparator isn't statically foldable)."""
    expr = maybe_coalesce
    while isinstance(expr, BuildParenthetical):
        expr = expr.content  # type: ignore[assignment]
    if not isinstance(expr, BuildFunction):
        return set()
    if expr.operator != FunctionType.COALESCE:
        return set()
    if len(expr.arguments) < 2:
        return set()
    rhs_value = _literal_value(rhs)
    if rhs_value is None:
        return set()
    for default in expr.arguments[1:]:
        default_value = _literal_value(default)
        if default_value is None:
            return set()
        outcome = _eval_literal_comparison(default_value, op, rhs_value)
        if outcome is None or outcome is True:
            return set()
    return concepts_implied_non_null(expr.arguments[0])


def holds_at_zero(atom: object) -> tuple[BuildConcept, bool] | None:
    """For a comparison of a concept to a literal, either way round: the
    concept, and whether the comparison holds where it reads 0 (a COUNT over
    no rows)."""
    while isinstance(atom, BuildParenthetical):
        atom = atom.content
    if not isinstance(atom, BuildComparison):
        return None
    sides = [(atom.left, atom.operator, atom.right)]
    if (flipped := _flip_op(atom.operator)) is not None:
        sides.append((atom.right, flipped, atom.left))
    for value, op, rhs in sides:
        while isinstance(value, BuildParenthetical):
            value = value.content  # type: ignore[assignment]
        literal = _literal_value(rhs)
        if not isinstance(value, BuildConcept) or literal is None:
            continue
        outcome = _eval_literal_comparison(0, op, literal)
        if outcome is not None:
            return value, outcome
    return None


def _zero_default_proves(atom: BuildComparison) -> set[str]:
    """A COUNT (``zero_on_empty``) is 0 on a row its group has none for: the
    planner coalesces a padded one to 0. It reads as ``coalesce(count, 0)``,
    so it proves its group present only when 0 fails the comparison."""
    at_zero = holds_at_zero(atom)
    if at_zero is None or at_zero[1] or not at_zero[0].zero_on_empty:
        return set()
    return {at_zero[0].address}


def zero_rejections(condition: object, membership: bool = True) -> set[str]:
    """Concepts ``condition`` is false for wherever they read 0 (``n >= 1``):
    a COUNT over no rows is 0, not NULL, so only these reject a group that
    counted none. A conjunction rejects what either side does, a disjunction
    what both do. Without ``membership``, a literal ``in`` list rejects
    nothing."""
    if isinstance(condition, BuildParenthetical):
        return zero_rejections(condition.content, membership)
    if isinstance(condition, BuildConditional):
        left = zero_rejections(condition.left, membership)
        right = zero_rejections(condition.right, membership)
        return (
            left | right if condition.operator == BooleanOperator.AND else left & right
        )
    if not membership and _is_membership(condition):
        return set()
    at_zero = holds_at_zero(condition)
    return {at_zero[0].address} if at_zero is not None and not at_zero[1] else set()


def _is_membership(atom: object) -> bool:
    return isinstance(atom, BuildComparison) and atom.operator in (
        ComparisonOperator.IN,
        ComparisonOperator.NOT_IN,
    )


def holds_on_absent_group(atom: BoolExpr) -> bool:
    """Whether `atom` can hold for a key no group of the aggregate it reads
    formed: a COUNT reads 0 there, any other aggregate NULL. Joining the rows to
    the groups the atom kept cannot decide such an atom, since a key it
    rejected looks the same there as a key with no rows."""
    if not isinstance(atom, BuildConceptArgs):
        return False
    aggregates = [c for c in atom.row_arguments if c.is_aggregate]
    if not aggregates:
        return False
    at_zero = holds_at_zero(atom)
    if at_zero is not None and at_zero[0].zero_on_empty:
        return at_zero[1]
    if (absent := _literal_membership_on_absent(atom)) is not None:
        return absent
    proofs = gather_non_null_proofs(atom)
    return not any(c.address in proofs and not c.zero_on_empty for c in aggregates)


def args_holding_on_absent(atom: BoolExpr) -> frozenset[str]:
    """The aggregates `atom` reads whose absent group can let it hold: all of
    them when the atom itself holds there, else each one nothing proves non-null
    (`sum(x) by * is null and max(x) by city > 3` holds wherever the total is
    padding, however `max` is decided), and each COUNT, which reads 0 there,
    not NULL (`min(x) by species - count(id) by * > 3` holds on 5 - 0),
    unless a comparison of it to a literal rejects 0 (`count(id) by k = 2`).
    A literal membership list does not count as rejecting 0 here: that atom is
    decided whole, by `_literal_membership_on_absent`."""
    if not isinstance(atom, BuildConceptArgs):
        return frozenset()
    aggregates = [c for c in atom.row_arguments if c.is_aggregate]
    if holds_on_absent_group(atom):
        return frozenset(c.address for c in aggregates)
    proofs = gather_non_null_proofs(atom)
    rejected = zero_rejections(atom, membership=False)
    return frozenset(
        c.address
        for c in aggregates
        if (c.zero_on_empty and c.address not in rejected)
        or (not c.zero_on_empty and c.address not in proofs)
    )


def _literal_membership_on_absent(atom: BoolExpr) -> bool | None:
    """`agg(x) by k in (5, 3)` on a key no group formed: the aggregate reads 0
    (a COUNT) or NULL there, and membership is identity matching."""
    if not (
        isinstance(atom, BuildSubselectComparison)
        and isinstance(atom.left, BuildConcept)
        and atom.left.is_aggregate
        and isinstance(atom.right, (tuple, list))
        and atom.operator in (ComparisonOperator.IN, ComparisonOperator.NOT_IN)
        and all(
            v is None or (isinstance(v, (int, float, str)) and not isinstance(v, bool))
            for v in atom.right
        )
    ):
        return None
    member = (0 if atom.left.zero_on_empty else None) in atom.right
    return member if atom.operator == ComparisonOperator.IN else not member


def non_null_proofs(
    condition: BoolExpr,
) -> set[str]:
    """Concept addresses that this condition forces non-null in surviving rows.

    Logical-stage analysis: only descends through null-propagating operators,
    not ``IS NOT NULL``. The merge-stage caller can't see how merged join keys
    will materialize as ``COALESCE(left.k, right.k)`` at SQL time, so honoring
    ``IS NOT NULL`` here would claim a shared key non-null on either side
    individually. The post-CTE ``DowngradeFullJoinOnGuards`` pass operates on
    materialized SQL and can safely honor the fuller form.
    """
    proofs: set[str] = set()
    for atom in decompose_condition(condition):
        if isinstance(atom, BuildParenthetical):
            if isinstance(
                atom.content,
                BoolExpr,
            ):
                proofs |= non_null_proofs(atom.content)
            continue
        if not isinstance(atom, BuildComparison):
            continue
        if atom.operator in NULL_PROPAGATING_OPS:
            proofs |= concepts_implied_non_null(atom.left)
            proofs |= concepts_implied_non_null(atom.right)
        else:
            proofs |= membership_proves_non_null(atom)
    return proofs


def _forced_true_proofs(value: object) -> set[str]:
    """Non-null proofs carried by ``<value> = True`` / ``IS True``.

    Forcing ``value`` TRUE forces the boolean expression it names to be
    satisfied, so everything THAT condition proves non-null holds too, both
    for an inline condition and for a concept whose lineage is one (a flag
    defined as ``x is not null`` proves ``x`` non-null when forced TRUE)."""
    while isinstance(value, BuildParenthetical):
        value = value.content  # type: ignore[assignment]
    if isinstance(value, BuildConcept) and isinstance(value.lineage, CONDITION_TYPES):
        return condition_proves_non_null(value.lineage)
    if isinstance(value, CONDITION_TYPES):
        return condition_proves_non_null(value)
    return set()


def _unwrap_parens(value: object) -> object:
    while isinstance(value, BuildParenthetical) or (
        isinstance(value, BuildFunction)
        and value.operator == FunctionType.PARENTHETICAL
        and len(value.arguments) == 1
    ):
        value = (
            value.content
            if isinstance(value, BuildParenthetical)
            else value.arguments[0]
        )
    return value


def _forced_false_proofs(value: object) -> set[str]:
    """`not (x is null)` reads `coalesce(x is null, False) = False`: forcing
    the null test FALSE forces `x` non-null."""
    value = _unwrap_parens(value)
    if (
        isinstance(value, BuildFunction)
        and value.operator == FunctionType.COALESCE
        and all(a is False for a in value.arguments[1:])
    ):
        value = _unwrap_parens(value.arguments[0])
    if (
        isinstance(value, BuildComparison)
        and value.operator == ComparisonOperator.IS
        and is_null_literal(value.right)
    ):
        return concepts_implied_non_null(value.left)
    return set()


def _non_null_constant(value: object) -> bool:
    """A non-null literal, or a `const` concept bound to one."""
    if (
        isinstance(value, BuildConcept)
        and value.derivation == Derivation.CONSTANT
        and isinstance(value.lineage, BuildFunction)
        and value.lineage.operator == FunctionType.CONSTANT
        and len(value.lineage.arguments) == 1
    ):
        value = value.lineage.arguments[0]
    return _literal_value(value) is not None


def membership_proves_non_null(atom: BuildComparison) -> set[str]:
    """Membership matches by identity: a NULL probe matches a NULL member, and
    neither form yields NULL. ``x in S`` proves ``x`` only when ``S`` holds no
    NULL: a list of non-null literals, or a set the build proved NULL-free
    (``null_free_members``). ``x not in S`` keeps a NULL ``x`` whenever ``S``
    is NULL-free, so it proves nothing."""
    if atom.operator != ComparisonOperator.IN:
        return set()
    right = atom.right
    while isinstance(right, BuildParenthetical):
        right = right.content  # type: ignore[assignment]
    if isinstance(right, (ListWrapper, TupleWrapper)):
        elements = list(right.val) if isinstance(right, TupleWrapper) else list(right)
        null_free = all(_non_null_constant(x) for x in elements)
    else:
        null_free = (
            isinstance(atom, BuildSubselectComparison) and atom.null_free_members
        )
    return concepts_implied_non_null(atom.left) if null_free else set()


def comparison_proves_non_null(
    atom: BuildComparison,
) -> set[str]:
    """Concept addresses a single comparison forces non-null in surviving rows.

    Leaf logic of this module's null-proof walkers, which differ only in
    their handling of nested conditionals/``BETWEEN``.
    """
    left, right, op = atom.left, atom.right, atom.operator
    if (
        op in (ComparisonOperator.IN, ComparisonOperator.NOT_IN)
        and isinstance(left, BuildFunction)
        and left.operator == FunctionType.ROW_TUPLE
    ):
        # row-tuple membership renders as a null-safe existence match, so a
        # NULL component still matches a NULL member
        return set()
    if op == ComparisonOperator.IS_NOT:
        # `<expr> IS NOT NULL`: every concept inside the expression is non-null.
        if is_null_literal(right):
            return concepts_implied_non_null(left)
        if is_null_literal(left):
            return concepts_implied_non_null(right)
        return set()
    if op == ComparisonOperator.IS:
        # `<expr> IS NULL` wants NULLs and proves nothing; `X IS True`/`IS False`
        # (any non-null literal) forces the operands non-null, like an equality.
        if is_null_literal(right) or is_null_literal(left):
            return set()
        proofs = concepts_implied_non_null(left) | concepts_implied_non_null(right)
        if right is True:
            proofs |= _forced_true_proofs(left)
        if left is True:
            proofs |= _forced_true_proofs(right)
        return proofs
    if op == ComparisonOperator.IN:
        return (
            membership_proves_non_null(atom)
            | _coalesce_primary_proves_non_null(left, op, right)
            | _zero_default_proves(atom)
        )
    if op in NULL_PROPAGATING_OPS:
        proofs = concepts_implied_non_null(left) | concepts_implied_non_null(right)
        if op == ComparisonOperator.EQ:
            if right is True:
                proofs |= _forced_true_proofs(left)
            if left is True:
                proofs |= _forced_true_proofs(right)
            if right is False:
                proofs |= _forced_false_proofs(left)
        # Peer through a ``coalesce(PRIMARY, defaults...)`` wrapper when every
        # default statically fails the comparison. The renderer wraps
        # ``count(...)`` in ``coalesce(..., 0)``, so predicates like ``> 0``
        # over the wrapped column would otherwise be opaque.
        proofs |= _coalesce_primary_proves_non_null(left, op, right)
        proofs |= _zero_default_proves(atom)
        flipped = _flip_op(op)
        if flipped is not None:
            proofs |= _coalesce_primary_proves_non_null(right, flipped, left)
        return proofs
    return set()


def _atom_proves_non_null(atom: BoolExpr, between: bool) -> set[str]:
    if isinstance(atom, BuildParenthetical):
        return _atom_proves_non_null(atom.content, between)  # type: ignore[arg-type]
    if isinstance(atom, BuildConditional) and atom.operator == BooleanOperator.OR:
        # A surviving row satisfies at least one unknown disjunct; only concepts
        # non-null under every disjunct are proven.
        sets = [_proves_non_null(d, between) for d in _non_null_or_disjuncts(atom)]
        return set.intersection(*sets) if sets else set()
    if isinstance(atom, BuildConditional) and atom.operator == BooleanOperator.AND:
        # ``decompose_condition`` returns the whole AND as one chunk when a
        # child isn't in ``CONDITION_TYPES`` (a bare ``BuildFunction``); walk
        # both sides so proofs beside the opaque child still contribute.
        return _atom_proves_non_null(
            atom.left, between  # type: ignore[arg-type]
        ) | _atom_proves_non_null(
            atom.right, between  # type: ignore[arg-type]
        )
    if between and isinstance(atom, BuildBetween):
        # all three operands must be non-null for the row to survive
        return (
            concepts_implied_non_null(atom.left)
            | concepts_implied_non_null(atom.low)
            | concepts_implied_non_null(atom.high)
        )
    if not isinstance(atom, BuildComparison):
        return set()
    return comparison_proves_non_null(atom)


def _proves_non_null(condition: BoolExpr, between: bool) -> set[str]:
    return {
        addr
        for atom in decompose_condition(condition)
        for addr in _atom_proves_non_null(atom, between)
    }


def condition_proves_non_null(
    condition: BoolExpr,
) -> set[str]:
    """Concept addresses a *fully applied* condition forces non-null.

    Unlike ``non_null_proofs`` (merge stage; ignores ``IS NOT NULL`` because a
    merged join key may materialize as ``COALESCE(left, right)``), this honors
    ``IS NOT NULL`` too. Safe only for a node's own output columns under the
    WHERE that node itself applies, rendered through the same source map, so
    the condition reads each column exactly as the output does.
    """
    return _proves_non_null(condition, between=False)


def drop_proven_non_null(
    concepts: list[BuildConcept], condition: BoolExpr | None
) -> list[BuildConcept]:
    """``concepts`` minus those ``condition`` forces non-null."""
    if not condition or not concepts:
        return concepts
    proven = condition_proves_non_null(condition)
    return [c for c in concepts if c.address not in proven]


def gather_non_null_proofs(cond: BoolExpr) -> set[str]:
    """Concept addresses a condition forces non-null in surviving rows, in
    the form join narrowing consumes: ``IS NOT NULL``, ``BETWEEN`` and
    OR-of-ANDs all count. Sound for a join whose sides are materialized
    relations (a CTE, or one datasource of a merge), never for a merged key
    that will render as a cross-source COALESCE."""
    return _proves_non_null(cond, between=True)


def padding_disjuncts(atom: BoolExpr) -> list[set[str]]:
    """An AND atom as the columns each of its disjuncts forces non-null: one
    set for a plain atom, none when some disjunct forces nothing."""
    if proof := gather_non_null_proofs(atom):
        return [proof]
    groups = gather_or_groups(atom)
    return groups[0] if groups else []


def gather_or_groups(cond: BoolExpr) -> list[list[set[str]]]:
    """Per-OR-atom disjunct proof sets, for side-level (not concept-level)
    proofs. ``(a.x = 1 OR a.y = 2)`` proves no single concept non-null, but
    every disjunct forces the ``a`` side present, enough to drop ``a``'s
    unmatched rows. Only kept when every disjunct proves something."""
    groups: list[list[set[str]]] = []
    for atom in decompose_condition(cond):
        disjuncts = _non_null_or_disjuncts(atom)
        if len(disjuncts) < 2:
            continue
        sets = [gather_non_null_proofs(d) for d in disjuncts]
        if all(sets):
            groups.append(sets)
    return groups


def partial_addresses(source: ProofSource) -> set[str]:
    """Addresses a source covers only PARTIALLY: it does not hold the full
    set of that concept's values.

    A filter on a partial concept cannot promote an OUTER join to a stricter
    one: the other side's unmatched rows are meaningful (their value simply
    is not in this partial source), and the predicate renders from the
    complete side anyway, so requiring the value non-null does not reject the
    NULL-padded rows. ``customer LEFT JOIN orders`` (orders partial for
    ``customer.id``: promoting would drop no-order customers) versus
    ``customer LEFT JOIN customer_address`` (the address PK is complete, so a
    non-null filter legitimately forces INNER)."""
    if isinstance(source, BuildDatasource):
        return set()
    return {c.address for c in source.partial_concepts}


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


def side_padding_proofs(atom: BoolExpr, columns: set[str]) -> list[set[str]]:
    """`padding_disjuncts` kept to the side's own columns: a column the side
    neither holds nor derives from one it holds (the partner's `year`) is read
    off the partner on a padded row."""
    concepts = {c.address: c for c in atom.concept_arguments}
    return [
        {
            address
            for address in proof
            if address in columns
            or (address in concepts and lineage_reads_any([concepts[address]], columns))
        }
        for proof in padding_disjuncts(atom)
    ]


def lineage_reads_any(
    starts: Iterable[BuildConcept], addresses: Collection[str]
) -> bool:
    """Whether one of `starts`, or a concept their lineage reads, is in
    `addresses`."""
    seen: set[str] = set()
    stack = list(starts)
    while stack:
        current = stack.pop()
        if current.address in addresses:
            return True
        if current.address in seen or current.lineage is None:
            continue
        seen.add(current.address)
        stack.extend(current.lineage.concept_arguments)
    return False
