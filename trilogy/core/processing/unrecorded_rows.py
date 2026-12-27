"""What a WHERE says of a row holding no record of what it reads: `x > 5` is
unknown there, `fun > 5 or x > 5` may be true. A select keeps such a row beside
a one-row value (`formal/Trilogy/Population.lean`, `padded`)."""

from dataclasses import replace
from typing import Any

from trilogy.core.enums import (
    BooleanOperator,
    Derivation,
    FunctionType,
    Modifier,
    Purpose,
)
from trilogy.core.models.build.concept import (
    BuildConcept,
    get_concept_arguments,
)
from trilogy.core.models.build.conditions import (
    BoolExpr,
    BuildBetween,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildWhereClause,
)
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import (
    BuildFunction,
    is_grain_pinned,
)
from trilogy.core.processing.discovery_utility import stored_scalar


def _stored_keys(concept: BuildConcept) -> set[str] | None:
    """The keys of the stored columns a value reads, or None where it reads
    more than the columns of its own row (an aggregate, a window)."""
    if concept.derivation == Derivation.CONSTANT or stored_scalar(concept):
        return set()
    if concept.derivation == Derivation.AGGREGATE and concept.grain.total:
        return set()
    if concept.derivation == Derivation.ROOT:
        return set(concept.keys or ()) or {concept.address}
    if concept.derivation != Derivation.BASIC:
        return None
    return keys_read(concept.lineage.concept_arguments if concept.lineage else [])


def keys_read(concepts: list[BuildConcept]) -> set[str] | None:
    out: set[str] = set()
    for concept in concepts:
        keys = _stored_keys(concept)
        if keys is None:
            return None
        out |= keys
    return out


def _parents(key: str, environment: BuildEnvironment) -> dict[str, bool]:
    """The keys `key` determines through the sources at its grain, and whether
    each may have a row with no `key` (a city, where trees list only some)."""
    found: dict[str, bool] = {}
    pending = [(key, False)]
    while pending:
        current, childless = pending.pop()
        for source in environment.datasources.values():
            if source.grain.components != {current}:
                continue
            for column in source.columns:
                address = column.concept.address
                if column.concept.purpose != Purpose.KEY or address in (key, current):
                    continue
                may_lack = childless or Modifier.PARTIAL in column.modifiers
                if found.get(address, False) >= may_lack and address in found:
                    continue
                found[address] = may_lack
                pending.append((address, may_lack))
    return found


def _listed(key: str, environment: BuildEnvironment) -> bool:
    """A source holds every value of `key`, those with no child row too."""
    return any(
        source.grain.components == {key}
        and any(c.concept.address == key and c.is_complete for c in source.columns)
        for source in environment.datasources.values()
    )


def _known_without(expr: Any, keys: set[str] | None) -> Any:
    """`expr` as far as a row holding none of `keys` (None: no key at all)
    knows it, or None. A `coalesce` is known up to the first argument that
    reads one: NULL there leaves it unknown, not at its next argument."""
    read = keys_read(get_concept_arguments(expr))
    if read is not None and not (read if keys is None else read & keys):
        return expr
    if isinstance(expr, BuildParenthetical):
        return _known_without(expr.content, keys)
    if isinstance(expr, BuildComparison):
        left = _known_without(expr.left, keys)
        right = _known_without(expr.right, keys)
        if left is None or right is None:
            return None
        return replace(expr, left=left, right=right)
    if (
        not isinstance(expr, BuildFunction)
        or expr.operator not in (FunctionType.COALESCE, FunctionType.PARENTHETICAL)
        or is_grain_pinned(expr)
    ):
        return None
    known: list = []
    for argument in expr.arguments:
        part = _known_without(argument, keys)
        if part is not None:
            known.append(part)
        if part is not argument:
            break
    return replace(expr, arguments=known) if known else None


def _without_keys(condition: object, keys: set[str] | None = None) -> BoolExpr | None:
    """What decides `condition` on a row holding none of `keys`, or no key at
    all: a part that reads one is unknown there, a null test too. None where
    nothing does."""
    if isinstance(condition, BuildParenthetical):
        inner = _without_keys(condition.content, keys)
        return None if inner is None else BuildParenthetical(content=inner)
    if isinstance(condition, BuildConditional):
        left = _without_keys(condition.left, keys)
        right = _without_keys(condition.right, keys)
        if left is not None and right is not None:
            return replace(condition, left=left, right=right)
        if condition.operator == BooleanOperator.AND:
            return None
        return left if left is not None else right
    if not isinstance(condition, (BuildComparison, BuildBetween)):
        return None
    if any(condition.existence_arguments):
        return None
    known = _known_without(condition, keys)
    return known if isinstance(known, (BuildComparison, BuildBetween)) else None


def keyless_condition(
    rows: list[BuildConcept], where: BuildWhereClause, environment: BuildEnvironment
) -> BuildWhereClause | None:
    """The WHERE as a row with none of the select's keys reads it, where one
    may be kept: `where pop > 15 select tree, 1` keeps a city with no trees."""
    keys = keys_read([c for c in rows if c.derivation == Derivation.ROOT])
    read = keys_read(list(where.row_arguments))
    if not keys or not read or read <= keys or any(where.existence_arguments):
        return None
    reduced = _without_keys(where.conditional, keys)
    parents = [_parents(key, environment) for key in keys]
    if reduced is None or not any(
        all(p.get(k, False) for p in parents) and _listed(k, environment)
        for k in read - keys
    ):
        return None
    return BuildWhereClause(conditional=reduced)


def without_records(where: BuildWhereClause) -> BuildWhereClause | None:
    """The WHERE as a row holding no record reads it, where a part of it could
    be true there: `where 1 = 1 or x > 100` keeps one over no `x`. The engine
    evaluates that part, so a literal is told true or false nowhere here."""
    reduced = _without_keys(where.conditional)
    return None if reduced is None else BuildWhereClause(conditional=reduced)
