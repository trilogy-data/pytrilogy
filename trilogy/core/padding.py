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
from dataclasses import replace

from trilogy.core.constants import ALL_ROWS_ADDRESS, rowset_alias_prefix
from trilogy.core.enums import (
    BooleanOperator,
    Derivation,
    FunctionType,
    Granularity,
    JoinType,
)
from trilogy.core.models.author.concept import Concept
from trilogy.core.models.author.lineage import (
    MultiSelectLineage,
    RowsetItem,
    SelectLineage,
)
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BoolExpr, BuildConditional
from trilogy.core.models.build.functions import BuildAggregateWrapper
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildRowsetItem,
    BuildSelectLineage,
)
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.utility import assume_unique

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
    """A `by *` aggregate, or a value over one; a rowset's column is its row's."""
    lineage = concept.lineage
    if (
        concept.address in seen
        or lineage is None
        or isinstance(lineage, BuildRowsetItem)
    ):
        return False
    seen.add(concept.address)
    if isinstance(lineage, BuildAggregateWrapper):
        return any(b.address == ALL_ROWS_ADDRESS for b in lineage.by)
    return any(_total(a, seen) for a in lineage.concept_arguments)


def statement_pads(statement: BuildSelectLineage | BuildMultiSelectLineage) -> bool:
    """Whether a selected value may pad a row beside empty rows: where it
    selects one (a row's value over a total, `case when ... then max(x) by *
    end`, is the row's); a rowset's body decides its own (`plan_nested_select`).
    Under a WHERE, only beside a total: its row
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
    return statement.where_clause is None or any(
        c.granularity == Granularity.SINGLE_ROW and _total(c, set())
        for c in statement.output_components
    )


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


def _aggregates_one_row(cte: CTE, shown: set[str] | None = None) -> bool:
    """Aggregates alone over a one-row input, no GROUP BY, and a WHERE (if
    any) of that row, none of the aggregates: the input row may be none (an
    empty rowset, a WHERE keeping nothing). Of the final CTE, the columns the
    statement shows."""
    visible = [c for c in _visible(cte) if shown is None or c.address in shown]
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


def _gate_host(cte: CTE, parent: str, seen: set[str]) -> CTE | None:
    """The CTE at or under `cte` joining the one-row CTE `parent` on
    nothing, where a WHERE over `parent`'s values filters what `cte` reads."""
    if cte.name in seen:
        return None
    seen.add(cte.name)
    if any(
        isinstance(j, Join)
        and j.right.name == parent
        and not j.pairs
        and not j.concepts
        for j in cte.joins
    ):
        return cte
    for p in cte.parent_ctes:
        if isinstance(p, CTE) and (host := _gate_host(p, parent, seen)) is not None:
            return host
    return None


def _one_row_origin(cte: CTE | UnionCTE, address: str, total: str) -> str | None:
    """The one-row CTE, other than `total`, a column of `cte` is read off."""
    sources = cte.source_map.get(address, []) if isinstance(cte, CTE) else []
    for parent in cte.parent_ctes:
        if parent.name not in sources or not isinstance(parent, CTE):
            continue
        if (
            parent.name != total
            and not parent.grain.components
            and totals_by_all(parent)
        ):
            return parent.name
        if (origin := _one_row_origin(parent, address, total)) is not None:
            return origin
    return None


def _one_row(condition: BoolExpr | None) -> bool:
    reads = condition.concept_arguments if condition is not None else []
    return bool(reads) and all(c.granularity == Granularity.SINGLE_ROW for c in reads)


def _total_join(join: Join | UnnestJoin, gated: bool) -> CTE | None:
    """A join on nothing to a total: FULL beside a WHERE, or FULL/RIGHT (or
    INNER, grouped by the gate) to a total whose own WHERE is the gate."""
    if (
        not isinstance(join, Join)
        or join.pairs
        or join.concepts
        or join.guard
        or join.condition is not None
        or not isinstance(join.right, CTE)
        or not totals_by_all(join.right)
    ):
        return None
    allowed = (JoinType.FULL, JoinType.RIGHT_OUTER) if gated else (JoinType.FULL,)
    if join.join_type in allowed:
        return join.right
    # an INNER join to a total grouped by the gate is that gate too
    if gated and join.join_type == JoinType.INNER and _grouped_by_gate(join.right):
        return join.right
    return None


def _grouped_by_gate(total: CTE) -> bool:
    return total.group_to_grain and any(
        c.granularity == Granularity.SINGLE_ROW for c in total.group_concepts
    )


def _drop_one_row_keys(
    total: CTE, final: CTE, ctes: list[CTE | UnionCTE], shown: set[str]
) -> None:
    """A FULL-joined total grouped by a one-row value nothing reads off it (a
    gate the rows were filtered on below) is one row over none: the keyed
    side keeps its rows apart from it."""
    readers = [
        c for c in ctes if isinstance(c, CTE) and c is not total and c is not final
    ]
    drop = {
        c.address
        for c in total.group_concepts
        if c.granularity == Granularity.SINGLE_ROW
        and c.address not in shown
        and not any(
            total.name in r.source_map.get(c.address, []) and _reads(r, c.address)
            for r in readers
        )
    }
    if drop:
        total.output_columns = assume_unique(
            [c for c in total.output_columns if c.address not in drop]
        )
        total.hidden_concepts -= drop
        for address in drop:
            sources = final.source_map.get(address, [])
            if len(sources) > 1 and total.name in sources:
                final.source_map[address] = [n for n in sources if n != total.name]


def _reads(cte: CTE, address: str) -> bool:
    """A column `cte` projects or filters on, not one its source map only
    carries."""
    read = [*cte.output_columns]
    if cte.condition is not None:
        read += cte.condition.concept_arguments
    for j in cte.joins:
        if isinstance(j, Join):
            read += [c for p in j.pairs for c in (p.left, p.right)] + (j.concepts or [])
    return any(c.address == address for c in read)


def _gates(final: CTE) -> list[CTE]:
    """One-row CTEs the final reads from, or INNER-joins on nothing, under a
    condition of one row: each keeps every row or none."""
    sides = [
        j.right
        for j in final.joins
        if isinstance(j, Join)
        and j.join_type == JoinType.INNER
        and not j.pairs
        and not j.concepts
        and j.condition is None
    ]
    joined = {j.right.name for j in final.joins if isinstance(j, Join)}
    sides += [
        p
        for p in final.parent_ctes
        if p.name == final.base_name and p.name not in joined
    ]
    return [
        c
        for c in sides
        if isinstance(c, CTE) and not c.grain.components and _one_row(c.condition)
    ]


def _reads_cte(cte: CTE | UnionCTE, name: str, seen: set[str]) -> bool:
    if cte.name in seen:
        return False
    seen.add(cte.name)
    return any(p.name == name or _reads_cte(p, name, seen) for p in cte.parent_ctes)


def _visit(
    cte: CTE | UnionCTE,
    by_name: dict[str, CTE | UnionCTE],
    done: set[str],
    out: list[CTE | UnionCTE],
) -> None:
    if cte.name in done:
        return
    done.add(cte.name)
    for parent in cte.parent_ctes:
        if parent.name in by_name:
            _visit(by_name[parent.name], by_name, done, out)
    out.append(cte)


def _in_dependency_order(ctes: list[CTE | UnionCTE]) -> None:
    by_name = {c.name: c for c in ctes}
    out: list[CTE | UnionCTE] = []
    done: set[str] = set()
    for cte in ctes:
        _visit(cte, by_name, done, out)
    ctes[:] = out


def _padded_totals(cte: CTE) -> list[CTE]:
    """Totals joined on nothing, padded: of a keyless CTE, any aggregates
    without a GROUP BY, which read the rows it keeps too."""
    keyless = not cte.grain.components
    return [
        j.right
        for j in cte.joins
        if isinstance(j, Join)
        and j.join_type in (JoinType.FULL, JoinType.RIGHT_OUTER)
        and not j.pairs
        and not j.concepts
        and isinstance(j.right, CTE)
        and (totals_by_all(j.right) or (keyless and _aggregates_rows(j.right)))
    ]


def _aggregates_rows(cte: CTE) -> bool:
    return (
        not cte.group_concepts
        and not cte.grain.components
        and bool(_visible(cte))
        and all(isinstance(c.lineage, BuildAggregateWrapper) for c in _visible(cte))
    )


def _gate_totals(final: CTE, ctes: list[CTE | UnionCTE]) -> None:
    """A total padded beside rows a gate keeps reads the rows it keeps: the
    total over none where the gate fails."""
    gates = _gates(final)
    moved = False
    for total in _padded_totals(final):
        for gate in gates:
            if not _reads_cte(total, gate.name, set()):
                total.parent_ctes = assume_unique([*total.parent_ctes, gate])
                total.joins = [
                    *total.joins,
                    Join(right=gate, join_type=JoinType.INNER),
                ]
                moved = True
    if moved:
        _in_dependency_order(ctes)


def _base_on_sides(
    final: CTE, gates: list[CTE], sides: list[CTE], condition: BoolExpr | None
) -> None:
    """A keyless final reading values off a gate stands on its sides, each one
    row unless a HAVING rejects it, with the gate beside them: where the gate
    keeps nothing its values are over no rows (a count 0), not no row."""
    names = {g.name for g in gates}
    if (
        condition is not None
        or final.base_name not in names
        # a side collapsed over its one-row input is no row over none
        or not all(s.group_to_grain for s in sides)
    ):
        return
    base = sides[0]
    final.parent_ctes = assume_unique([*sides, *gates])
    final.base_name_override = base.name
    final.base_alias_override = base.name
    final.joins = [
        *(Join(right=s, join_type=JoinType.INNER) for s in sides[1:]),
        *(Join(right=g, join_type=JoinType.LEFT_OUTER) for g in gates),
    ]
    final.zero_filled = final.zero_filled | {
        c.address
        for c in _visible(final)
        if _count_of(c) and set(final.source_map.get(c.address, [])) <= names
    }


def _on_nothing(join: Join | UnnestJoin) -> bool:
    return (
        isinstance(join, Join)
        and not join.pairs
        and not join.concepts
        and not join.guard
        and join.condition is None
    )


def _where_to_gate(final: CTE) -> None:
    """A keyless final's WHERE of one-row values, all read off one keyless
    parent, filters that parent: it becomes the gate."""
    where = final.condition
    if where is None or not _one_row(where) or final.condition_placement.having:
        return
    names = {
        n for c in where.concept_arguments for n in final.source_map.get(c.address, [])
    }
    parent = next((p for p in final.parent_ctes if {p.name} == names), None)
    if not isinstance(parent, CTE) or parent.grain.components or parent.group_concepts:
        return
    parent.condition = (
        where
        if parent.condition is None
        else BuildConditional(
            left=parent.condition, right=where, operator=BooleanOperator.AND
        )
    )
    final.condition = None


def gate_keyless(
    final: CTE, ctes: list[CTE | UnionCTE], shown: set[str], where: set[str]
) -> None:
    """A keyless select is one row however few rows its WHERE keeps: each of
    its aggregates reads the rows a one-row gate keeps, and the gate filters
    no row of the select itself."""
    if (
        final.grain.components
        or final.semi_join_filters
        or not all(_on_nothing(j) for j in final.joins)
        # a final aggregating its own rows filters them before it does
        or not all(final.source_map.get(c.address) for c in _visible(final))
    ):
        return
    _where_to_gate(final)
    gates = [
        g
        for g in _gates(final)
        if g.condition is not None
        and {c.address for c in g.condition.concept_arguments} <= where
    ]
    sides = [p for p in final.parent_ctes if p not in gates]
    if (
        not gates
        or not sides
        or not all(isinstance(p, CTE) and _aggregates_rows(p) for p in sides)
    ):
        return
    for side in sides:
        assert isinstance(side, CTE)
        for gate in gates:
            side.joins = [
                (
                    replace(j, join_type=JoinType.INNER)
                    if isinstance(j, Join)
                    and j.right.name == gate.name
                    and j.join_type == JoinType.LEFT_OUTER
                    and _on_nothing(j)
                    else j
                )
                for j in side.joins
            ]
            if not _reads_cte(side, gate.name, set()):
                side.parent_ctes = assume_unique([*side.parent_ctes, gate])
                side.joins = [*side.joins, Join(right=gate, join_type=JoinType.INNER)]
    _in_dependency_order(ctes)
    names = {g.name for g in gates}
    condition = final.condition
    if (
        condition is not None
        and {c.address for c in condition.concept_arguments} <= where
    ):
        condition = None
    read = [*final.output_columns, *(condition.concept_arguments if condition else [])]
    if any(n in names for c in read for n in final.source_map.get(c.address, [])):
        _base_on_sides(
            final, gates, [s for s in sides if isinstance(s, CTE)], condition
        )
        return
    if any(c.address in shown for g in gates for c in _visible(g)):
        return
    base = sides[0]
    final.parent_ctes = assume_unique(list(sides))
    if final.base_name_override in names:
        final.base_name_override = base.name
    if final.base_alias_override in names:
        final.base_alias_override = base.name
    final.joins = [
        j
        for j in final.joins
        if isinstance(j, Join) and j.right.name not in names | {base.name}
    ]
    for address, sources in list(final.source_map.items()):
        kept = [n for n in sources if n not in names]
        if kept:
            final.source_map[address] = kept
        else:
            del final.source_map[address]
    final.condition = condition


def _gate_left_beside_total(final: CTE, statement: BuildSelectLineage) -> bool:
    """A WHERE of one-row values left on a final that shows a total holds of
    every row or of none: where none, the final is empty and the total's one
    row is still the answer (`Population.padded_survives_beside_total`)."""
    return (
        statement.where_clause is not None
        and statement.having_clause is None
        and _one_row(final.condition)
        and any(
            c.granularity == Granularity.SINGLE_ROW and c.aggregate_lineage
            for c in statement.output_components
        )
    )


def gate_beside_total(final: CTE, ctes: list[CTE | UnionCTE], shown: set[str]) -> None:
    """A WHERE of one-row values, read off a padded total's one-row parent,
    holds of every row or of none, so the total reads the rows it keeps and
    the total's row survives it (`Population.padded_survives_beside_total`):
    `A FULL JOIN t on 1=1 WHERE w` becomes `A [LEFT JOIN p on 1=1] RIGHT JOIN
    t on w`, t's input filtered by w and no longer grouped by p's value. A
    total already filtered by w (`A RIGHT JOIN t on 1=1`, t grouped by p's
    value so that it is empty when w fails) is the same plan."""
    if final.semi_join_filters:
        return
    gated = final.condition is None
    for join in final.joins:
        total = _total_join(join, gated)
        if not isinstance(join, Join) or total is None:
            continue
        where = total.condition if gated else final.condition
        if where is None and join.join_type == JoinType.FULL:
            _drop_one_row_keys(total, final, ctes, shown)
            continue
        if (
            where is None
            or not _one_row(where)
            or (not gated and total.condition is not None)
        ):
            continue
        reader = total if gated else final
        names = {
            _one_row_origin(reader, c.address, total.name)
            for c in where.concept_arguments
        }
        if len(names) != 1 or None in names:
            continue
        parent = next(c for c in ctes if c.name in names)
        host = _gate_host(total, parent.name, set())
        if not isinstance(parent, CTE) or host is None:
            continue
        addresses = {c.address for c in where.concept_arguments}
        if host is not total or not gated:
            host.condition = (
                where
                if host.condition is None
                else BuildConditional(
                    left=host.condition, right=where, operator=BooleanOperator.AND
                )
            )
        if not gated and _sides_read(final, total, host) and not addresses & shown:
            final.condition = None
            return
        read_elsewhere = {
            a
            for c in ctes
            if c is not final and isinstance(c, CTE)
            for a in addresses
            if total.name in c.source_map.get(a, []) and _reads(c, a)
        }
        drop = addresses - read_elsewhere
        total.output_columns = assume_unique(
            [c for c in total.output_columns if c.address not in drop]
        )
        total.hidden_concepts -= drop
        known = {p.name for p in final.parent_ctes}
        outputs = {
            p.name: {c.address for c in p.output_columns} - _hidden(p)
            for p in final.parent_ctes
        }
        rest = [j for j in final.joins if j is not join]
        for address in addresses:
            host.source_map[address] = [parent.name]
            # a keyed side carrying the gate reads it with no join to `parent`
            sources = [
                n
                for n in final.source_map.get(address, [])
                if n != total.name and address in outputs.get(n, set())
            ]
            final.source_map[address] = sources or [parent.name]
        if parent.name not in known and any(
            final.source_map.get(a) == [parent.name] for a in addresses
        ):
            final.parent_ctes = assume_unique([*final.parent_ctes, parent])
            rest.append(Join(right=parent, join_type=JoinType.LEFT_OUTER))
        final.joins = rest + [
            replace(join, join_type=JoinType.RIGHT_OUTER, condition=where)
        ]
        final.condition = None
        return


def _hidden(cte: CTE | UnionCTE) -> set[str]:
    return cte.hidden_concepts if isinstance(cte, CTE) else set()


def _sides_read(final: CTE, total: CTE, host: CTE) -> bool:
    """Every side beside the total reads its rows through `host`, which now
    holds the WHERE: the final need not apply it again."""
    sides = [p for p in final.parent_ctes if p.name != total.name]
    return bool(sides) and all(
        p.name == host.name or _reads_cte(p, host.name, set()) for p in sides
    )


def _count_of(concept: BuildConcept) -> bool:
    lineage = concept.lineage
    if isinstance(lineage, BuildRowsetItem):
        return _count_of(lineage.content)
    return isinstance(lineage, BuildAggregateWrapper) and (
        lineage.function.operator in (FunctionType.COUNT, FunctionType.COUNT_DISTINCT)
    )


def _zero_fill_beside_total(final: CTE, bodies: dict[str, tuple[bool, bool]]) -> None:
    """A count on the row padded beside a total counts an absent group: 0.
    A rowset body's count is 0 only beside that body's own total; a count
    another body holds is a lookup there, NULL beside a total it is no part
    of."""
    for join in final.joins:
        total = _total_join(join, True)
        if (
            total is None
            or not isinstance(join, Join)
            or join.join_type == JoinType.INNER
        ):
            continue
        owners = {_body_of(c, bodies) for c in _visible(total)}
        body = owners.pop() if len(owners) == 1 else None
        final.zero_filled = final.zero_filled | {
            c.address
            for c in _visible(final)
            if _count_of(c)
            and _body_of(c, bodies) == body
            and total.name not in final.source_map.get(c.address, [])
        }


def mark_padding(
    ctes: list[CTE | UnionCTE],
    statement: BuildSelectLineage | BuildMultiSelectLineage,
    environment: Environment,
) -> None:
    final = ctes[-1]
    if not isinstance(final, CTE) or not isinstance(statement, BuildSelectLineage):
        return
    shown = {c.address for c in statement.output_components}
    # a WHERE the final holds is the statement's, not a body's folded into it
    own_where = statement.where_clause is not None or final.condition is None
    final.pad_rows = pads_constants(final, statement)
    final.pad_total = pads_total(statement)
    for cte in list(ctes):
        if isinstance(cte, CTE) and not cte.semi_join_filters:
            _gate_totals(cte, ctes)
    if statement.where_clause is not None:
        where = {c.address for c in statement.where_clause.concept_arguments}
        gate_keyless(final, ctes, shown, where)
    if statement_pads(statement):
        gate_beside_total(final, ctes, shown)
        final.pad_total = final.pad_total or _gate_left_beside_total(final, statement)
    else:
        final.where_filters_total = statement.where_clause is not None
    bodies: dict[str, tuple[bool, bool]] | None = None
    if final.joins:
        bodies = _keyed_bodies(environment)
        _zero_fill_beside_total(final, bodies)
    for cte in ctes:
        if not isinstance(cte, CTE) or cte.grain.components or not _visible(cte):
            continue
        bodies = _keyed_bodies(environment) if bodies is None else bodies
        keyless, cte.total_of_constants = _totals_over_kept(cte, statement, bodies)
        cte.keeps_empty_total = keyless or totals_by_all(cte)
        cte.total_over_kept = keyless and _aggregates_one_row(
            cte, shown if cte is final and own_where else None
        )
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
