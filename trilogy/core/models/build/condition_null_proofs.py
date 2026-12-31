"""What a condition proves non-null: forced-true and forced-false proofs,
membership, coalesce primaries and the padding disjuncts a side admits."""

from __future__ import annotations

from collections.abc import Collection, Iterable, Sequence

from trilogy.core.enums import (
    GROUP_STRICT_AGGREGATES,
    NULL_STRICT_FUNCTIONS,
    BooleanOperator,
    ComparisonOperator,
    Derivation,
    FunctionType,
    WindowType,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.condition_atoms import (
    CONDITION_TYPES,
    _eval_literal_comparison,
    _flip_op,
    _literal_value,
    decompose_condition,
    is_null_literal,
)
from trilogy.core.models.build.conditions import (
    BoolExpr,
    BuildBetween,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildSubselectComparison,
)
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFunction,
    BuildNavigationWindowItem,
    is_grain_pinned,
)
from trilogy.core.models.build.null_reads import null_sensitive
from trilogy.core.models.core import ListWrapper, TupleWrapper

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


def concepts_implied_non_null(value: object, per_group: bool = False) -> set[str]:
    """Concepts whose individual non-nullness is implied when ``value`` evaluates non-null.

    Descends only into ``NULL_STRICT_FUNCTIONS``: any other function
    (``COALESCE``, ``concat``, an aggregate) can produce a non-null result
    from a NULL argument, so descending past it would over-claim.
    ``per_group`` also descends into ``GROUP_STRICT_AGGREGATES``, for a caller
    asking about a group whose every row is NULL (a padded one).
    """
    if isinstance(value, BuildConcept):
        # a padded COUNT reads 0, never NULL (see `_zero_default_proves`), and
        # a named default its default (see `_coalesce_primary_proves_non_null`)
        if value.zero_on_empty or _names_a_default(value):
            return set()
        return {value.address}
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


def _names_a_default(value: BuildConcept) -> bool:
    return value.derivation is Derivation.BASIC and null_sensitive(value)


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
    expr = _unwrap_parens(maybe_coalesce)
    named: set[str] = set()
    if isinstance(expr, BuildConcept) and _names_a_default(expr):
        named = {expr.address}
        expr = _unwrap_parens(expr.lineage)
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
    primary = concepts_implied_non_null(expr.arguments[0])
    return primary | named if primary else set()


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
    value = _named_expression(value)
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


def _named_expression(value: object) -> object:
    """What a flag tests, its grain pin's expression included."""
    value = _unwrap_parens(value)
    if isinstance(value, BuildConcept) and value.lineage is not None:
        value = value.lineage
    if isinstance(value, BuildFunction) and is_grain_pinned(value):
        value = value.arguments[0]
    return _unwrap_parens(value)


def _forced_false_proofs(value: object) -> set[str]:
    """`not (x is null)` reads `coalesce(x is null, False) = False`: forcing
    the null test FALSE forces `x` non-null."""
    value = _named_expression(value)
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


# scalar functions that can return non-null from nullable inputs; a BASIC
# derivation through anything else propagates its arguments' nullability
NULL_SUPPRESSING_FUNCTIONS = {
    FunctionType.COALESCE,
    FunctionType.CASE,
    FunctionType.SIMPLE_CASE,
    # concat()/concat_ws() skip NULL arguments (CONCAT_STRICT `||` propagates)
    FunctionType.CONCAT,
    FunctionType.CONCAT_WS,
}


def propagates_argument_nulls(concept: BuildConcept) -> bool:
    if concept.derivation != Derivation.BASIC:
        return False
    lineage = concept.lineage
    # a comparison of a NULL is NULL (`height > 2`); only `is [not] null` is not
    if isinstance(lineage, BuildComparison):
        return lineage.operator not in (
            ComparisonOperator.IS,
            ComparisonOperator.IS_NOT,
        )
    if isinstance(lineage, BuildBetween):
        return True
    if not isinstance(lineage, BuildFunction):
        return False
    return lineage.operator not in NULL_SUPPRESSING_FUNCTIONS


def _counts_window(concept: BuildConcept) -> bool:
    return isinstance(
        concept.lineage, BuildNavigationWindowItem
    ) and concept.lineage.type in (WindowType.COUNT, WindowType.COUNT_DISTINCT)


def zero_unmatched(concept: object) -> bool:
    """0 on the row its side leaves unmatched and never NULL on another: a
    count, or a product of them."""
    if not isinstance(concept, BuildConcept):
        return False
    lineage = concept.lineage
    if concept.derivation == Derivation.BASIC:
        return (
            isinstance(lineage, BuildFunction)
            and lineage.operator == FunctionType.MULTIPLY
            and all(zero_unmatched(a) for a in lineage.arguments)
        )
    return concept.zero_on_empty or _counts_window(concept)
