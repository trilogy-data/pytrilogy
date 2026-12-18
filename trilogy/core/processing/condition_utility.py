from __future__ import annotations

from collections.abc import Callable, Iterable
from datetime import date, datetime
from typing import Any

from trilogy.constants import MagicConstants
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    DatePart,
    Derivation,
    FunctionClass,
)
from trilogy.core.models.build.concept import BuildConcept, BuildConceptArgs
from trilogy.core.models.build.conditions import (
    BoolExpr,
    BuildBetween,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildSubselectComparison,
    BuildWhereClause,
)
from trilogy.core.models.build.datasource import BuildDatasource
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildCaseElse,
    BuildCaseWhen,
    BuildFilterItem,
    BuildFunction,
    BuildWindowItem,
)
from trilogy.core.models.core import (
    ArrayType,
    DataType,
    ListWrapper,
    MapType,
    MapWrapper,
    NumericType,
    TraitDataType,
    TupleWrapper,
)
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.datasource import QueryDatasource
from trilogy.core.processing.condition_atoms import (
    CONDITION_TYPES,
    decompose_condition,
    is_null_literal,
)
from trilogy.core.processing.condition_domains import (
    ExcludedEnumValues,
    simplify_conditions,
)
from trilogy.core.processing.condition_implication import (
    condition_implies,
    conditions_mutually_exclusive,
)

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
    seen: set[str] | None = None,
) -> bool:
    seen = set() if seen is None else seen
    if isinstance(element, PARENTHETICAL_TYPES):
        return is_scalar_condition(element.content, materialized, seen)
    elif isinstance(element, SUBSELECT_TYPES):
        # A membership is placed by its left operand (the set is sourced
        # separately); an aggregate left (`grouping(a) in (0,1)`) must reach HAVING.
        return is_scalar_condition(element.left, materialized, seen)
    elif isinstance(element, COMPARISON_TYPES):
        return is_scalar_condition(
            element.left, materialized, seen
        ) and is_scalar_condition(element.right, materialized)
    elif isinstance(element, BETWEEN_TYPES):
        return (
            is_scalar_condition(element.left, materialized, seen)
            and is_scalar_condition(element.low, materialized, seen)
            and is_scalar_condition(element.high, materialized, seen)
        )
    elif isinstance(element, FUNCTION_TYPES):
        if element.operator in FunctionClass.AGGREGATE_FUNCTIONS.value:
            return False
        return all(
            is_scalar_condition(x, materialized, seen) for x in element.arguments
        )
    elif isinstance(element, CONCEPT_TYPES):
        if materialized and element.address in materialized:
            return True
        # lineage is a DAG: a concept already walked was scalar
        if element.address in seen:
            return True
        seen.add(element.address)
        # Recurse into the lineage so an aggregate wrapped behind a concept
        # name (directly, in an expression, or in a boolean) is seen and
        # routed to HAVING rather than inlined in WHERE.
        if element.lineage and isinstance(
            element.lineage,
            AGGREGATE_TYPES + FUNCTION_TYPES + CONDITION_TYPES,
        ):
            return is_scalar_condition(element.lineage, materialized, seen)
        return True
    elif isinstance(element, AGGREGATE_TYPES):
        return is_scalar_condition(element.function, materialized, seen)
    elif isinstance(element, CONDITIONAL_TYPES):
        return is_scalar_condition(
            element.left, materialized, seen
        ) and is_scalar_condition(element.right, materialized)
    elif isinstance(element, (BuildCaseWhen,)):
        return is_scalar_condition(
            element.comparison, materialized
        ) and is_scalar_condition(element.expr, materialized, seen)
    elif isinstance(element, (BuildCaseElse,)):
        return is_scalar_condition(element.expr, materialized, seen)
    elif isinstance(element, MagicConstants):
        return True
    return True


def gather_windows(
    element: Any,
    materialized: set[str] | None = None,
    seen: set[str] | None = None,
) -> list[BuildWindowItem]:
    """Every window function that ``element`` must emit: it appears in the tree
    and is not already a materialized column. A materialized window concept is
    a plain column reference; an inline one must lower to QUALIFY since SQL
    forbids windows in WHERE/HAVING. Windows nested inside arithmetic/case
    wrappers are reached too. A concept is expanded once: lineage is a DAG,
    and walking it per path is exponential in its depth."""
    seen = set() if seen is None else seen
    if isinstance(element, WINDOW_TYPES):
        return [element]
    elif isinstance(element, PARENTHETICAL_TYPES):
        return gather_windows(element.content, materialized, seen)
    elif isinstance(element, COMPARISON_TYPES):
        return gather_windows(element.left, materialized, seen) + gather_windows(
            element.right, materialized
        )
    elif isinstance(element, BETWEEN_TYPES):
        return (
            gather_windows(element.left, materialized, seen)
            + gather_windows(element.low, materialized, seen)
            + gather_windows(element.high, materialized, seen)
        )
    elif isinstance(element, CONDITIONAL_TYPES):
        return gather_windows(element.left, materialized, seen) + gather_windows(
            element.right, materialized
        )
    elif isinstance(element, FUNCTION_TYPES):
        return [
            w for x in element.arguments for w in gather_windows(x, materialized, seen)
        ]
    elif isinstance(element, AGGREGATE_TYPES):
        return gather_windows(element.function, materialized, seen)
    elif isinstance(element, (BuildCaseWhen,)):
        return gather_windows(element.comparison, materialized, seen) + gather_windows(
            element.expr, materialized
        )
    elif isinstance(element, (BuildCaseElse,)):
        return gather_windows(element.expr, materialized, seen)
    elif isinstance(element, CONCEPT_TYPES):
        if materialized and element.address in materialized:
            return []
        if element.address in seen or not element.reads_window:
            return []
        seen.add(element.address)
        if element.lineage is not None:
            return gather_windows(element.lineage, materialized, seen)
        return []
    return []


def contains_window(element: Any, materialized: set[str] | None = None) -> bool:
    """True when ``element`` must emit a window function. See ``gather_windows``."""
    return bool(gather_windows(element, materialized))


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
