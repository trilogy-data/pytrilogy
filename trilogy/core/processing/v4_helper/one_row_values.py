"""Which of a select's outputs are one row whatever its rows are.

A total (`count(x) by *`, or any aggregate of a select with no keys) reads the
rows a WHERE kept, so it is one row whatever the WHERE keeps; the keys beside it
may have none. The rows are joined onto the one-row values, so where there are
none the select shows one row with NULL keys (`formal/Trilogy/Population.lean`,
`padded`).

A value over both (`(count(x) by *) + x`), or one that is not NULL over missing
rows (`coalesce(sum(x), 0)`), is computed above the join, where the padded row
evaluates it like any other: its operands are the outputs planned.
"""

from dataclasses import dataclass, field

from trilogy.core.enums import (
    ZERO_DIVISOR_FUNCTIONS,
    Derivation,
    Granularity,
)
from trilogy.core.models.build.concept import (
    BuildConcept,
)
from trilogy.core.models.build.condition_null_proofs import (
    gather_non_null_proofs,
    propagates_argument_nulls,
    zero_unmatched,
)
from trilogy.core.models.build.conditions import (
    BuildWhereClause,
)
from trilogy.core.models.build.environment import BuildEnvironment
from trilogy.core.models.build.functions import (
    BuildFunction,
)
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildSelectLineage,
)
from trilogy.core.processing.unrecorded_rows import (
    keyless_condition,
    keys_read,
    without_records,
)
from trilogy.core.processing.v4_helper.materialized_scan import lineage_sourceable

ROW_VALUES = (Derivation.AGGREGATE, Derivation.WINDOW)


@dataclass
class SelectSides:
    """The columns each side holds: the select's outputs, or the operands of
    one computed above the join."""

    totals: list[BuildConcept] = field(default_factory=list)
    scalars: list[BuildConcept] = field(default_factory=list)
    constants: list[BuildConcept] = field(default_factory=list)
    rows: list[BuildConcept] = field(default_factory=list)
    # the condition set whose one row is the sides, where no total is
    kept: BuildWhereClause | None = None


def _arguments(concept: BuildConcept) -> list[BuildConcept]:
    return concept.lineage.concept_arguments if concept.lineage else []


def is_single(concept: BuildConcept) -> bool:
    """A one-row value of the select's own; a rowset's column is a key of its
    reader, of a one-row body too."""
    return (
        concept.granularity == Granularity.SINGLE_ROW
        and concept.derivation != Derivation.ROWSET
    )


def _reads_any(concept: BuildConcept, addresses: set[str]) -> bool:
    return any(
        a.address in addresses or _reads_any(a, addresses) for a in _arguments(concept)
    )


def _over_row_value(concept: BuildConcept) -> bool:
    """An aggregate or a window of the rows, or an expression over one."""
    return (concept.derivation in ROW_VALUES and not is_single(concept)) or (
        concept.derivation == Derivation.BASIC
        and any(_over_row_value(a) for a in _arguments(concept))
    )


def _over_unmatched_count(lineage: object) -> bool:
    if (
        not isinstance(lineage, BuildFunction)
        or lineage.operator not in ZERO_DIVISOR_FUNCTIONS
    ):
        return False
    divisor = lineage.arguments[1]
    return (
        isinstance(divisor, BuildConcept)
        and not is_single(divisor)
        and zero_unmatched(divisor)
    )


def _null_unmatched(concept: BuildConcept) -> bool:
    """NULL on the padded row by what it reads there: a NULL, or a divisor
    that counts the rows, 0 there (`guard_divisor`)."""
    if concept.derivation != Derivation.BASIC:
        return not (is_single(concept) or zero_unmatched(concept))
    if _over_unmatched_count(concept.lineage):
        return True
    return propagates_argument_nulls(concept) and any(
        _null_unmatched(a) for a in _arguments(concept)
    )


def _over_one_row(concept: BuildConcept) -> bool:
    return any(
        (is_single(a) and a.derivation != Derivation.CONSTANT)
        or (a.derivation == Derivation.BASIC and _over_one_row(a))
        for a in _arguments(concept)
    )


def _computed_above(concept: BuildConcept, shown: set[str], grain: set[str]) -> bool:
    """A row's value the padded row evaluates: over a one-row value, over an
    aggregate or a window that leaves it a value, over a column shown beside
    it, or of the select's keys. Any other is NULL there whatever it computes."""
    return (
        concept.derivation == Derivation.BASIC
        and bool(_arguments(concept))
        and (
            _over_one_row(concept)
            or (
                _over_row_value(concept)
                and not _null_unmatched(concept)
                and not zero_unmatched(concept)
            )
            or (
                not propagates_argument_nulls(concept)
                and (concept.address not in grain or _reads_any(concept, shown))
            )
        )
    )


def _only_stored(concept: BuildConcept, environment: BuildEnvironment) -> bool:
    """A source holds the value and none gives what it is computed from, so it
    can only be read: a published table without the rows behind it."""
    return (
        concept.derivation == Derivation.BASIC
        and concept.canonical_address in environment.materialized_canonical_concepts
        and not all(
            lineage_sourceable(a, environment, set()) for a in _arguments(concept)
        )
    )


def _place(
    concept: BuildConcept,
    sides: SelectSides,
    shown: set[str],
    grain: set[str],
    environment: BuildEnvironment,
) -> None:
    if concept.derivation == Derivation.CONSTANT:
        sides.constants.append(concept)
    elif _only_stored(concept, environment):
        (sides.scalars if is_single(concept) else sides.rows).append(concept)
    elif concept.derivation == Derivation.BASIC and (
        is_single(concept) or _computed_above(concept, shown, grain)
    ):
        for argument in _arguments(concept):
            _place(argument, sides, shown, grain, environment)
        if not _arguments(concept):
            sides.constants.append(concept)
    elif not is_single(concept):
        sides.rows.append(concept)
    elif concept.lineage is None:
        sides.scalars.append(concept)
    else:
        sides.totals.append(concept)


def _having_rejects_padding(built: BuildSelectLineage, sides: SelectSides) -> bool:
    """The HAVING needs a value the padded row holds NULL: beside constants
    alone, that row is never shown."""
    if built.having_clause is None:
        return False
    proven = gather_non_null_proofs(built.having_clause.conditional)
    return any(r.address in proven and not zero_unmatched(r) for r in sides.rows)


def _merged_constant(concept: BuildConcept, environment: BuildEnvironment) -> bool:
    """A key merged with a constant, or an expression over constants."""
    if concept.derivation == Derivation.CONSTANT:
        return True
    if concept.derivation == Derivation.BASIC:
        return all(_merged_constant(a, environment) for a in _arguments(concept))
    twins = [environment.alias_origin_lookup.get(p) for p in concept.pseudonyms]
    return any(t is not None and t.derivation == Derivation.CONSTANT for t in twins)


def select_sides(
    built: BuildSelectLineage | BuildMultiSelectLineage,
    outputs: list[BuildConcept],
    environment: BuildEnvironment,
) -> SelectSides | None:
    """The sides of a select, or None for one that is all rows, or that has
    only scalars, which the WHERE keeps or drops as it does a row."""
    if not isinstance(built, BuildSelectLineage) or environment.grouping is not None:
        return None
    if not any(
        is_single(c) for c in outputs if c.address not in built.hidden_components
    ):
        # a value's grain says whose row it is on: one of a key's grain is that
        # row's, whatever total it reads, and a total only the HAVING reads is
        # tested, not shown
        return None
    sides = SelectSides()
    where = built.where_clause
    shown = {c.address for c in outputs}
    for concept in outputs:
        _place(
            concept,
            sides,
            shown - {concept.address},
            built.grain.components,
            environment,
        )
    if sides.rows:
        # beside a key (a one-row body's column is one) a bare aggregate groups
        # by it
        sides.rows += [t for t in sides.totals if not t.grain.total]
        sides.totals = [t for t in sides.totals if t.grain.total]
    elif sides.totals and all(t.derivation == Derivation.FILTER for t in sides.totals):
        # `(count(id) by *) ? c` alone is the rows `c` keeps
        return None
    if where is not None:
        sides.kept = keyless_condition(
            sides.rows, where, environment
        ) or without_records(where)
    if sides.totals:
        return sides
    if not sides.rows:
        # a condition that reads no record is a filter like any other
        filters = where is None or keys_read(list(where.row_arguments)) == set()
        return None if filters or sides.kept is None else sides
    if not (sides.scalars or sides.constants) or all(
        _merged_constant(r, environment) for r in sides.rows
    ):
        return None
    if _having_rejects_padding(built, sides):
        return None
    return sides if where is None or sides.kept else None
