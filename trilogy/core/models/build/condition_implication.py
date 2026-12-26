"""Whether one condition implies another: pinned and allowed values, value
implication and mutual exclusion."""

from __future__ import annotations

from trilogy.core.enums import BooleanOperator, ComparisonOperator
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import (
    _build_allowed_map,
    _literal_values,
    decompose_condition,
    is_null_literal,
)
from trilogy.core.models.build.conditions import (
    BoolExpr,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildSubselectComparison,
)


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


def condition_meets(query: BoolExpr, complete_where: BoolExpr) -> bool:
    """Whether a query's WHERE keeps only rows a table's `complete where`
    states. The table stores what the WHERE tests, a value over every row, so
    an atom matches whatever either side calls it. Between two of a query's own
    conditions one expression can be two values (`condition_implies`)."""
    if condition_implies(query, complete_where):
        return True
    held = [_unnamed(atom) for atom in decompose_condition(query)]
    return all(_unnamed(a) in held for a in decompose_condition(complete_where))


def _unnamed(value: object) -> object:
    """An atom with its columns told apart by what they compute."""
    if isinstance(value, BuildConcept):
        return value.canonical_address
    if isinstance(value, BuildParenthetical):
        return _unnamed(value.content)
    if isinstance(value, (BuildComparison, BuildConditional)) and not isinstance(
        value, BuildSubselectComparison
    ):
        return (value.operator, _unnamed(value.left), _unnamed(value.right))
    return value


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
