"""Selected values beside rows: an empty source still returns them.

A selected value is information available whatever the rows hold, so a
constant, a `by *` total or a stored `<*>` property beside keyed rows is one
row with NULL keys when the rows are empty (`select tree_id, 1` over no
trees is `(NULL, 1)`). A total or a stored property pads off its own side of
a keyless join (`_keyless_type`); a constant renders into the row scan, so
the final CTE's FROM is joined onto one row (`CTEFields.pad_rows`).

A filter restricts a select to the rows it keeps, so a select with a WHERE
or a HAVING pads nothing (`pads_allowed`), whichever CTE the filter was
pushed into. A select with no keys is not padding: its aggregates over no
rows are still its one row.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

from trilogy.core.constants import ALL_ROWS_ADDRESS, rowset_alias_prefix
from trilogy.core.enums import Derivation, FunctionType, Granularity, JoinType
from trilogy.core.models.author.concept import Concept
from trilogy.core.models.author.lineage import (
    MultiSelectLineage,
    RowsetItem,
    SelectLineage,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildRowsetItem,
    BuildSelectLineage,
)
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.joins import Join

# a one-row column read off a rowset or a source is a key of the select
KEYS = (Derivation.ROOT, Derivation.ROWSET)

OUTER_JOIN_TYPES = (JoinType.LEFT_OUTER, JoinType.RIGHT_OUTER, JoinType.FULL)

_ALLOWED: ContextVar[bool] = ContextVar("padding_allowed", default=True)


def pads_allowed() -> bool:
    return _ALLOWED.get()


def _filtered(select: object) -> bool:
    if isinstance(select, (SelectLineage, MultiSelectLineage)):
        return select.where_clause is not None or select.having_clause is not None
    return isinstance(select, (BuildSelectLineage, BuildMultiSelectLineage)) and (
        select.where_clause is not None or select.having_clause is not None
    )


def _reads_filtered_rowset(concepts: list[BuildConcept], seen: set[str]) -> bool:
    for concept in concepts:
        if concept.address in seen or concept.lineage is None:
            continue
        seen.add(concept.address)
        lineage = concept.lineage
        if isinstance(lineage, BuildRowsetItem) and _filtered(lineage.rowset.select):
            return True
        if _reads_filtered_rowset(lineage.concept_arguments, seen):
            return True
    return False


def _total(concept: BuildConcept, seen: set[str]) -> bool:
    """A `by *` aggregate, or a value over one."""
    lineage = concept.lineage
    if concept.address in seen or lineage is None:
        return False
    seen.add(concept.address)
    if isinstance(lineage, BuildAggregateWrapper):
        return any(b.address == ALL_ROWS_ADDRESS for b in lineage.by)
    return any(_total(a, seen) for a in lineage.concept_arguments)


def statement_pads(statement: BuildSelectLineage | BuildMultiSelectLineage) -> bool:
    """Whether a selected value may pad a row beside empty rows: where it
    selects one (a row's value over a total, `case when ... then max(x) by *
    end`, is the row's) and no rowset it reads (whose body is planned in the
    same pass) is filtered. Under a WHERE, only beside a total: its row
    survives whatever the WHERE keeps, a scalar's only where it kept a row
    (`padded_survives_beside_total`). A HAVING pads nothing."""
    if not isinstance(statement, BuildSelectLineage):
        return not _filtered(statement)
    if statement.having_clause is not None:
        return False
    if not any(
        c.granularity == Granularity.SINGLE_ROW for c in statement.output_components
    ):
        return False
    if statement.where_clause is not None and not any(
        c.granularity == Granularity.SINGLE_ROW and _total(c, set())
        for c in statement.output_components
    ):
        return False
    concepts = list(statement.local_concepts.values()) + statement.selection
    return not _reads_filtered_rowset(concepts, set())


@contextmanager
def padding_scope(allowed: bool) -> Iterator[None]:
    token = _ALLOWED.set(allowed)
    try:
        yield
    finally:
        _ALLOWED.reset(token)


def computed_constant(concept: BuildConcept) -> bool:
    """A constant, or an expression over constants alone."""
    if concept.derivation == Derivation.CONSTANT:
        return True
    if concept.derivation != Derivation.BASIC or concept.lineage is None:
        return False
    arguments = concept.lineage.concept_arguments
    return bool(arguments) and all(computed_constant(a) for a in arguments)


def _visible(final: CTE) -> list[BuildConcept]:
    return [c for c in final.output_columns if c.address not in final.hidden_concepts]


def pads_constants(final: CTE, statement: BuildSelectLineage) -> bool:
    """The final CTE selects a constant beside rows of a select that may pad."""
    visible = _visible(final)
    return (
        final.render_from_clause
        and statement_pads(statement)
        and any(computed_constant(c) for c in visible)
        and any(c.granularity != Granularity.SINGLE_ROW for c in visible)
    )


def pads_total(statement: BuildSelectLineage) -> bool:
    """A select with no keys whose WHERE tests a one-row value (`where
    count(x) by * > 2`) or that reads a filtered rowset: the plan may test
    the value, or read the rowset's one row, as a row of the aggregates,
    where none is no row though they still are one."""
    where = statement.where_clause
    visible = statement.output_components
    if statement.having_clause is not None or not (
        visible
        and all(
            c.granularity == Granularity.SINGLE_ROW and c.derivation not in KEYS
            for c in visible
        )
        and any(c.aggregate_lineage for c in visible)
    ):
        return False
    if where is not None and any(
        c.granularity == Granularity.SINGLE_ROW for c in where.conditional.row_arguments
    ):
        return True
    return _reads_filtered_rowset(list(visible), set())


def _keyed(selection: list[Concept] | list[BuildConcept]) -> bool:
    """A key is a row-grained column or a rowset's row; a stored `<*>` root is
    a value, not a key."""
    return any(
        c.derivation == Derivation.ROWSET or c.granularity != Granularity.SINGLE_ROW
        for c in selection
    )


def _keyed_bodies(environment: Environment) -> dict[str, tuple[bool, bool]]:
    """Whether each rowset's select has a key, and whether it is one row
    whatever it keeps (an aggregate, no HAVING), by its body columns'
    prefix."""
    out: dict[str, tuple[bool, bool]] = {}
    for concept in environment.concepts.values():
        lineage = concept.lineage
        if not isinstance(lineage, RowsetItem):
            continue
        select = lineage.rowset.select
        if not isinstance(select, SelectLineage):
            continue
        selection = [
            select.local_concepts.get(ref.address) or environment.concepts[ref.address]
            for ref in select.selection
        ]
        out[rowset_alias_prefix(lineage.rowset.name)] = (
            _keyed(selection),
            select.having_clause is None
            and any(c.derivation == Derivation.AGGREGATE for c in selection),
        )
    return out


def _aggregates_one_row(cte: CTE) -> bool:
    """Aggregates alone over a one-row input, no GROUP BY, and a WHERE (if
    any) of that row, none of the aggregates: the input row may be none (an
    empty rowset, a WHERE keeping nothing)."""
    visible = _visible(cte)
    where = cte.condition_placement.where
    return (
        not cte.group_to_grain
        and all(isinstance(c.lineage, BuildAggregateWrapper) for c in visible)
        and (
            where is None
            or not {c.address for c in where.row_arguments}
            & {c.address for c in visible}
        )
    )


def totals_by_all(cte: CTE) -> bool:
    """Every aggregate the CTE shows is a `by *` total: a value of every row,
    one row over none, whatever select reads it."""
    return all(
        (
            isinstance(c.lineage, BuildAggregateWrapper)
            or c.granularity == Granularity.SINGLE_ROW
        )
        and _total(c, set())
        for c in _visible(cte)
    )


def _body_of(concept: BuildConcept, bodies: dict[str, tuple[bool, bool]]) -> str | None:
    """The rowset body a column belongs to: read off it, or named by its
    alias prefix."""
    if isinstance(concept.lineage, BuildRowsetItem):
        return rowset_alias_prefix(concept.lineage.rowset.name)
    return next((p for p in bodies if concept.name.startswith(p)), None)


def _of_one_row_bodies(
    concept: BuildConcept, bodies: dict[str, tuple[bool, bool]]
) -> bool:
    """A value over constants and the columns of rowset bodies that are one
    row whatever they keep (no keys, an aggregate), so one row itself."""
    lineage = concept.lineage
    if computed_constant(concept):
        return True
    if isinstance(lineage, BuildRowsetItem):
        return bodies.get(_body_of(concept, bodies) or "") == (False, True)
    if isinstance(lineage, BuildAggregateWrapper):
        # a max or min of one row is that row's value; a count or sum is not
        if lineage.function.operator not in (FunctionType.MAX, FunctionType.MIN):
            return False
    elif concept.derivation != Derivation.BASIC or lineage is None:
        return False
    arguments = lineage.concept_arguments
    return bool(arguments) and all(_of_one_row_bodies(a, bodies) for a in arguments)


def _constant_of(concept: BuildConcept) -> bool:
    lineage = concept.lineage
    if isinstance(lineage, BuildRowsetItem):
        return computed_constant(lineage.content)
    return computed_constant(concept)


def _renders_constant(concept: BuildConcept, cte: CTE) -> bool:
    """A column the CTE computes from constants alone, a body's constant read
    off the rowset included."""
    if _constant_of(concept):
        return not cte.source_map.get(concept.address) or computed_constant(concept)
    lineage = concept.lineage
    if cte.source_map.get(concept.address) or lineage is None:
        return False
    arguments = lineage.concept_arguments
    return bool(arguments) and all(_renders_constant(a, cte) for a in arguments)


def _totals_over_kept(
    cte: CTE, statement: BuildSelectLineage, bodies: dict[str, tuple[bool, bool]]
) -> tuple[bool, bool]:
    """Whether the CTE's columns belong to a select with no keys (the
    statement's, or one rowset body's), and whether they are a body's
    constants whose aggregates the plan dropped as unread."""
    visible = _visible(cte)
    owners = {_body_of(c, bodies) for c in visible}
    if len(owners) == 1 and (owner := owners.pop()) in bodies:
        keyed, one_row = bodies[owner]
        return not keyed, (
            not keyed and one_row and all(_constant_of(c) for c in visible)
        )
    return not _keyed(statement.selection), False


def mark_padding(
    ctes: list[CTE | UnionCTE],
    statement: BuildSelectLineage | BuildMultiSelectLineage,
    environment: Environment,
) -> None:
    final = ctes[-1]
    if not isinstance(final, CTE) or not isinstance(statement, BuildSelectLineage):
        return
    final.pad_rows = pads_constants(final, statement)
    final.pad_total = pads_total(statement)
    bodies: dict[str, tuple[bool, bool]] | None = None
    for cte in ctes:
        if not isinstance(cte, CTE) or cte.grain.components or not _visible(cte):
            continue
        bodies = _keyed_bodies(environment) if bodies is None else bodies
        keyless, cte.total_of_constants = _totals_over_kept(cte, statement, bodies)
        cte.keeps_empty_total = keyless or totals_by_all(cte)
        cte.total_over_kept = keyless and _aggregates_one_row(cte)
    if _filtered(statement):
        return
    bodies = _keyed_bodies(environment) if bodies is None else bodies
    # the statement's own columns, read off one-row bodies, are one row too
    if all(
        not computed_constant(c) and _of_one_row_bodies(c, bodies)
        for c in statement.output_components
    ) and (
        final.group_to_grain
        or all(_renders_constant(c, final) for c in statement.output_components)
    ):
        final.total_of_constants = final.keeps_empty_total = True


def may_pad(ctes: list[CTE | UnionCTE]) -> bool:
    """A plan that can return a row the rows did not hold: a padded constant,
    or a keyless outer join."""
    for cte in ctes:
        if isinstance(cte, CTE) and cte.pad_rows:
            return True
        for join in cte.joins if isinstance(cte, CTE) else []:
            if (
                isinstance(join, Join)
                and join.join_type in OUTER_JOIN_TYPES
                and not join.pairs
                and not join.concepts
                and join.condition is None
            ):
                return True
    return False
