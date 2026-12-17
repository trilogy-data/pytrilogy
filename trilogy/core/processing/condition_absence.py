"""What a condition does on an absent group: whether it holds there, the
arguments that hold, a value at zero and the zero rejections."""

from __future__ import annotations

from trilogy.core.enums import BooleanOperator, ComparisonOperator
from trilogy.core.models.build import (
    BoolExpr,
    BuildConditional,
    BuildParenthetical,
    BuildSubselectComparison,
)
from trilogy.core.models.build_args import BuildConceptArgs
from trilogy.core.models.build_concept import BuildConcept
from trilogy.core.processing.condition_null_proofs import (
    gather_non_null_proofs,
    holds_at_zero,
)


def zero_rejections(condition: object) -> set[str]:
    """Concepts ``condition`` is false for wherever they read 0 (``n >= 1``):
    a COUNT over no rows is 0, not NULL, so only these reject a group that
    counted none. A conjunction rejects what either side does, a disjunction
    what both do."""
    if isinstance(condition, BuildParenthetical):
        return zero_rejections(condition.content)
    if isinstance(condition, BuildConditional):
        left = zero_rejections(condition.left)
        right = zero_rejections(condition.right)
        return (
            left | right if condition.operator == BooleanOperator.AND else left & right
        )
    at_zero = holds_at_zero(condition)
    return {at_zero[0].address} if at_zero is not None and not at_zero[1] else set()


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
    unless a comparison of it to a literal rejects 0 (`count(id) by k = 2`,
    `count(id) by k in (5, 3)`)."""
    if not isinstance(atom, BuildConceptArgs):
        return frozenset()
    aggregates = [c for c in atom.row_arguments if c.is_aggregate]
    if holds_on_absent_group(atom):
        return frozenset(c.address for c in aggregates)
    proofs = gather_non_null_proofs(atom)
    rejected = zero_rejections(atom)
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
