"""Selected values beside rows: an empty source still returns them.

A selected value is information available whatever the rows hold, so a
constant, a `by *` total or a stored `<*>` property beside keyed rows is one
row with NULL keys when the rows are empty (`select tree_id, 1` over no
trees is `(NULL, 1)`). A total or a stored property pads off its own side of
a keyless join (`_keyless_type`); a constant renders into the row scan, so
the final CTE's FROM is joined onto one row (`CTEFields.pad_rows`).

A WHERE restricts a select to the rows it keeps, so under one only a total
pads (`statement_pads`), whichever CTE the filter was pushed into. A HAVING
filters the completed rows, the padded one included. A select with no keys is
not padding: its aggregates over no rows are still its one row.

A value over a total and a row (`(count(x) by *) + x`) is at the grain of both,
so it pads as the pair selected apart does (`_pad_over_total`): the final joins
the total last and computes the value there. On the padded row a column is NULL
and a count is 0 (`_values_beside_total`).
"""

from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, replace
from typing import Any

from trilogy.core.constants import (
    ALL_ROWS_ADDRESS,
    is_kept_row,
    rowset_alias_prefix,
)
from trilogy.core.construction.concepts import arbitrary_to_concept
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    ConceptSource,
    Derivation,
    FunctionType,
    Granularity,
    JoinType,
)
from trilogy.core.functions.factory import FunctionFactory
from trilogy.core.models.author.concept import Concept, ConceptRef
from trilogy.core.models.author.conditions import Conditional, Parenthetical
from trilogy.core.models.author.functions import AggregateWrapper
from trilogy.core.models.author.lineage import (
    MultiSelectLineage,
    RowsetItem,
    SelectLineage,
)
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildConceptArgs,
)
from trilogy.core.models.build.condition_atoms import decompose_condition
from trilogy.core.models.build.condition_null_proofs import (
    concepts_implied_non_null,
    gather_non_null_proofs,
    lineage_reads_any,
)
from trilogy.core.models.build.condition_utility import combine_condition_atoms
from trilogy.core.models.build.conditions import (
    BoolExpr,
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
)
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFilterItem,
    BuildFunction,
    BuildNumberingWindowItem,
    BuildWindowItem,
)
from trilogy.core.models.build.lineage import (
    BuildMultiSelectLineage,
    BuildRowsetItem,
    BuildSelectLineage,
)
from trilogy.core.models.build.rowsets import body_column
from trilogy.core.models.core import ListWrapper, TupleWrapper
from trilogy.core.models.environment.environment import Environment
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.joins import Join
from trilogy.core.models.execute.sources import UnnestJoin
from trilogy.core.padded_values import (
    UnknownOnPadding,
    is_null,
    on_padded_row,
    typed_null,
)
from trilogy.utility import append_new, assume_unique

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


def _reads_stored_scalar(concept: BuildConcept, seen: set[str]) -> bool:
    if concept.address in seen or isinstance(concept.lineage, BuildRowsetItem):
        return False
    seen.add(concept.address)
    if concept.lineage is None:
        return (
            concept.granularity == Granularity.SINGLE_ROW
            and concept.derivation == Derivation.ROOT
        )
    return any(_reads_stored_scalar(a, seen) for a in concept.lineage.concept_arguments)


def _null_on_padding(concept: BuildConcept) -> bool:
    """A value that is NULL (a count 0) on the row padded over no rows: a
    row's, or a total, over nothing there."""
    lineage = concept.lineage
    if concept.granularity == Granularity.SINGLE_ROW and not concept.grain.total:
        return False
    if lineage is None or isinstance(
        lineage, (BuildAggregateWrapper, BuildFilterItem, BuildWindowItem)
    ):
        return True
    strict = concepts_implied_non_null(lineage)
    return any(
        a.address in strict and _null_on_padding(a) for a in lineage.concept_arguments
    )


def _literal_false(atom: BoolExpr) -> bool:
    return (
        isinstance(atom, BuildComparison)
        and atom.operator == ComparisonOperator.EQ
        and isinstance(atom.left, int)
        and isinstance(atom.right, int)
        and atom.left != atom.right
    )


def _rejects_padding(condition: BoolExpr) -> bool:
    """No row padded over no rows passes `condition`: it reads a NULL there, or
    folded to a literal no row passes."""
    if any(_literal_false(a) for a in decompose_condition(condition)):
        return True
    proven = gather_non_null_proofs(condition)
    return any(
        c.address in proven and _null_on_padding(c) for c in condition.concept_arguments
    )


def _row_over_total(concept: BuildConcept) -> bool:
    """A row expression the select writes over a total (`(count(x) by *) +
    x`): the total's row holds it. A model's own property over one is its
    key's, defined where the key is."""
    return (
        concept.granularity != Granularity.SINGLE_ROW
        and concept.metadata is not None
        and concept.metadata.concept_source == ConceptSource.SELECT
        and concept.derivation == Derivation.BASIC
        and concept.lineage is not None
        and any(
            _row_over_total(a)
            or (a.granularity == Granularity.SINGLE_ROW and a.grain.total)
            for a in concept.lineage.concept_arguments
        )
    )


def _shows_total(concept: BuildConcept) -> bool:
    """A total, or a value over one, that is on the total's own row."""
    return _row_over_total(concept) or (
        concept.grain.total and concept.granularity == Granularity.SINGLE_ROW
    )


def _shown(statement: BuildSelectLineage) -> list[BuildConcept]:
    """The outputs the select writes: a total its HAVING alone reads was
    added to be tested, not shown."""
    return [
        c
        for c in statement.output_components
        if c.address not in statement.hidden_components
        or c.metadata.concept_source == ConceptSource.SELECT
    ]


def body_pads(statement: BuildSelectLineage | BuildMultiSelectLineage) -> bool:
    """`statement_pads` of a rowset's body, which holds the totals its values
    read (`hold_totals`)."""
    if isinstance(statement, BuildSelectLineage) and any(
        _row_over_total(c) for c in _shown(statement)
    ):
        shown = {t.address for c in _shown(statement) for t in _totals_of(c)}
        statement = replace(
            statement, hidden_components=statement.hidden_components - shown
        )
    return statement_pads(statement)


def _having_admits_padding(statement: BuildSelectLineage) -> bool:
    """The row padded over no rows may pass the HAVING, and the select is not
    one row already."""
    having = statement.having_clause
    return having is None or not (
        all(c.granularity == Granularity.SINGLE_ROW for c in statement.selection)
        or _rejects_padding(having.conditional)
    )


def statement_pads(statement: BuildSelectLineage | BuildMultiSelectLineage) -> bool:
    """Whether a selected value may pad a row beside empty rows: where it
    selects one (a value over one and a row's is padded once planned,
    `_pad_over_total`); a rowset's body decides its own (`plan_nested_select`).
    Under a WHERE, only beside a total: its row
    survives whatever the WHERE keeps, a scalar's only where it kept a row
    (`padded_survives_beside_total`). A HAVING the padded row fails leaves
    nothing to pad."""
    if not isinstance(statement, BuildSelectLineage):
        return not _filtered(statement)
    values = [c for c in _shown(statement) if c.granularity == Granularity.SINGLE_ROW]
    if not values or not _having_admits_padding(statement):
        return False
    if statement.where_clause is None:
        return True
    # a stored scalar's condition left in the WHERE (a rowset body, a `then
    # where` stage) filters the scan its shown value reads: nothing to pad,
    # unless a `row_gate` holds the scalar's row
    return any(c.grain.total for c in values) and not (
        statement.row_gate is None
        and any(
            _reads_stored_scalar(c, set())
            for c in statement.where_clause.conditional.row_arguments
        )
        and any(_reads_stored_scalar(c, set()) for c in statement.output_components)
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


def _constants_beside_rows(shown: list[BuildConcept]) -> bool:
    return any(computed_constant(c) for c in shown) and any(
        c.granularity != Granularity.SINGLE_ROW for c in shown
    )


def pads_constants(final: CTE, statement: BuildSelectLineage) -> bool:
    """The final CTE selects a constant beside rows of a select that may pad."""
    visible = _visible(final)
    return (
        final.render_from_clause
        and statement_pads(statement)
        and _constants_beside_rows(visible)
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


def _keys_body(concept: Concept, environment: Environment) -> bool:
    """`_keyed`, reading a column of a body with no keys as the value it is."""
    lineage = concept.lineage
    if not isinstance(lineage, RowsetItem):
        return _keyed([concept])
    select = lineage.rowset.select
    if not isinstance(select, SelectLineage):
        return True
    return any(
        _keys_body(
            select.local_concepts.get(ref.address) or environment.concepts[ref.address],
            environment,
        )
        for ref in select.selection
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
            any(_keys_body(c, environment) for c in selection),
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
        and c.grain.total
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
    # a value the plan named is computed with the keyless body's it sits by
    if any(o in bodies and not bodies[o][0] for o in owners):
        owners.discard(None)
    if len(owners) > 1 and all(o in bodies and not bodies[o][0] for o in owners):
        return True, False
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


def _padded_base(cte: CTE) -> list[CTE]:
    """The total `cte` reads first, its rows joined to it on nothing."""
    base = next((p for p in cte.parent_ctes if p.name == cte.base_name), None)
    if not isinstance(base, CTE) or not totals_by_all(base) or not cte.joins:
        return []
    first = cte.joins[0]
    if not isinstance(first, Join) or first.pairs or first.concepts:
        return []
    keeps_base = first.join_type in (JoinType.FULL, JoinType.LEFT_OUTER)
    return [base] if keeps_base else []


def _aggregates_rows(cte: CTE) -> bool:
    return (
        not cte.group_concepts
        and not cte.grain.components
        and bool(_visible(cte))
        and all(isinstance(c.lineage, BuildAggregateWrapper) for c in _visible(cte))
    )


@dataclass(frozen=True)
class _BodyHaving:
    """A rowset body's HAVING atoms as written, what it reads, and what the
    body's WHERE does."""

    atoms: frozenset[str]
    reads: frozenset[str]
    where: frozenset[str]

    def holds(self, atom: BoolExpr) -> bool:
        addresses = {c.address for c in atom.row_arguments}
        return str(atom) in self.atoms or (
            addresses <= self.reads and not addresses <= self.where
        )


def _authored_atoms(condition: Any) -> list[str]:
    if isinstance(condition, Parenthetical):
        return _authored_atoms(condition.content)
    if isinstance(condition, Conditional) and condition.operator == BooleanOperator.AND:
        return _authored_atoms(condition.left) + _authored_atoms(condition.right)
    # a reference is written `ref:address`, a build concept by its address
    return [str(condition).replace("ref:", "")]


def _body_havings(environment: Environment) -> list[_BodyHaving]:
    selects = {
        concept.lineage.rowset.name: concept.lineage.rowset.select
        for concept in environment.concepts.values()
        if isinstance(concept.lineage, RowsetItem)
    }
    out = []
    for select in selects.values():
        having, where = select.having_clause, select.where_clause
        if having is not None:
            written = _authored_atoms(where.conditional) if where else []
            out.append(
                _BodyHaving(
                    atoms=frozenset(_authored_atoms(having.conditional))
                    - frozenset(written),
                    reads=frozenset(c.address for c in having.row_arguments),
                    where=frozenset(
                        c.address for c in (where.row_arguments if where else [])
                    ),
                )
            )
    return out


def _all_having(condition: BoolExpr, havings: list[_BodyHaving]) -> bool:
    return all(any(h.holds(a) for h in havings) for a in decompose_condition(condition))


def _gate_beside_rows(
    final: CTE, ctes: list[CTE | UnionCTE], havings: list[_BodyHaving]
) -> None:
    """The final joins a gate to rows a CTE below already padded with a total:
    the gate joins the rows there, before the total, whose row it keeps. A
    body's HAVING (`havings`) tests them after both."""
    if final.condition is not None or final.semi_join_filters:
        return
    gates = _gates(final)
    joins = [j for j in final.joins if isinstance(j, Join)]
    if len(gates) != 1 or len(final.joins) != 1 or len(joins) != 1:
        return
    gate = gates[0]
    side = next((p for p in final.parent_ctes if p.name == final.base_name), None)
    if (
        joins[0].right is not gate
        or not isinstance(side, CTE)
        or (side.condition is not None and not _all_having(side.condition, havings))
        or side.limit is not None
        or side.group_to_grain
        or not _padded_totals(side)
        or _reads_cte(side, gate.name, set())
        or any(
            gate.name in final.source_map.get(c.address, []) for c in _visible(final)
        )
        or any(c is not final and side in c.parent_ctes for c in ctes)
    ):
        return
    side.joins = [*joins, *side.joins]
    side.parent_ctes = assume_unique([*side.parent_ctes, gate])
    final.joins = []
    final.parent_ctes = assume_unique([p for p in final.parent_ctes if p is not gate])
    _in_dependency_order(ctes)


def _joins_own_gate(cte: CTE, final: CTE, statement: BuildSelectLineage) -> bool:
    """A rowset body's own gate reads no body: one over a column of a body is
    its reader's, and filters that body's padded row."""
    if cte is final and _filtered(statement):
        return False
    return not any(
        _reads_body(c, set())
        for gate in _gates(cte)
        for c in (gate.condition.concept_arguments if gate.condition else [])
    )


def _reads_body(concept: BuildConcept, seen: set[str]) -> bool:
    if concept.address in seen or concept.lineage is None:
        return False
    seen.add(concept.address)
    return isinstance(concept.lineage, BuildRowsetItem) or any(
        _reads_body(a, seen) for a in concept.lineage.concept_arguments
    )


def _gate_totals(final: CTE, ctes: list[CTE | UnionCTE]) -> None:
    """A total padded beside rows a gate keeps reads the rows it keeps: the
    total over none where the gate fails."""
    gates = _gates(final)
    moved = False
    for total in _padded_totals(final):
        for gate in gates:
            if not _reads_cte(total, gate.name, set()) and not _reads_cte(
                gate, total.name, set()
            ):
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


def _may_lose_total(statement: BuildSelectLineage) -> bool:
    """A select whose WHERE keeps nothing is still its total's one row
    (`Population.padded_survives_beside_total`). Where the plan does not end
    on that row, the row is written out beside it (`_needs_pad` drops it again
    for a plan that keeps its own once rendered)."""
    return (statement.where_clause is not None or statement.row_gate is not None) and (
        statement.having_clause is None and any(map(_shows_total, _shown(statement)))
    )


def _stored_scalars(
    concepts: Iterable[BuildConcept], ctes: list[CTE | UnionCTE]
) -> dict[str, CTE]:
    """The one-row CTE each stored scalar, or value of them, is read off by
    `concepts`, none through a rowset."""
    found: dict[str, CTE] = {}
    for concept in concepts:
        if (
            concept.address in found
            or concept.lineage is not None
            and not _reads_stored_scalar(concept, set())
        ):
            continue
        if source := _unfiltered_scalar(concept.address, ctes):
            found[concept.address] = source
        elif concept.lineage is not None:
            found |= _stored_scalars(concept.lineage.concept_arguments, ctes)
    return found


def _unfiltered_scalar(address: str, ctes: list[CTE | UnionCTE]) -> CTE | None:
    """A one-row CTE holding a stored scalar whatever the select keeps: one of
    the plan's, or a copy without its filter."""
    holding = [
        c
        for c in ctes
        if isinstance(c, CTE)
        and scalar_side(Join(right=c, join_type=JoinType.INNER))
        and any(o.address == address for o in _visible(c))
        and not c.joins
    ]
    for cte in holding:
        if not _source_filters(cte):
            return cte
    scan = next((c for c in holding if not c.parent_ctes), None)
    if scan is None:
        return None
    return replace(scan, name=f"{scan.name}_stored", condition=None)


def _write_padded_row(
    cte: CTE, values: dict[str, BuildConcept], ctes: list[CTE | UnionCTE]
) -> bool:
    """Set what `cte`'s columns hold on the padded row, each the value of
    `values`, or tell that one is not known there."""
    row = {}
    scalars = _stored_scalars(values.values(), ctes)
    for address, concept in values.items():
        try:
            value = on_padded_row(concept, scalars.keys())
        except UnknownOnPadding:
            return False
        if not is_null(value):
            row[address] = value
    cte.padded_row = row
    sides = {s.name: s for s in scalars.values()}
    cte.padded_scalars = list(sides.values())
    known = {c.name for c in ctes[: ctes.index(cte)]}
    if late := [s for name, s in sides.items() if name not in known]:
        ctes[:] = [*late, *(c for c in ctes if c.name not in sides or c.name in known)]
        _in_dependency_order(ctes)
    return True


def _padded_row(
    final: CTE, statement: BuildSelectLineage, ctes: list[CTE | UnionCTE]
) -> bool:
    keys = _null_keys(final, statement.grain.components)
    values = {c.address: c for c in _visible(final) if c.address not in keys}
    return _write_padded_row(final, values, ctes)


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
        if not gated and total is join.right and not _one_row(where):
            _filter_total(ctes, final, total, where)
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
            _drop_one_row_keys(total, final, ctes, shown)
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


def _ungroup_total(final: CTE, ctes: list[CTE | UnionCTE], shown: set[str]) -> None:
    """A WHERE comparing a row with a one-row value read off the total that
    is grouped by it: the rows read the value off its own CTE, and the total,
    no longer grouped, keeps its row."""
    where = final.condition
    if where is None or final.semi_join_filters or _one_row(where):
        return
    for join in final.joins:
        if (
            not isinstance(join, Join)
            or join.join_type != JoinType.INNER
            or not _on_nothing(join)
            or join.condition is not None
            or join.guard
            or not isinstance(total := join.right, CTE)
            or not totals_by_all(total)
            or not _grouped_by_gate(total)
            or total.condition is None
        ):
            continue
        keys = {c.address for c in total.group_concepts}
        names = {_one_row_origin(total, a, total.name) for a in keys}
        parent = next((c for c in ctes if c.name in names), None)
        if len(names) != 1 or not isinstance(parent, CTE) or keys & shown:
            continue
        _drop_one_row_keys(total, final, ctes, shown)
        if total.group_concepts:
            return
        for address in keys:
            final.source_map[address] = [parent.name]
        joins = [j for j in final.joins if j is not join]
        if all(p.name != parent.name for p in final.parent_ctes):
            final.parent_ctes = assume_unique([*final.parent_ctes, parent])
            joins.append(Join(right=parent, join_type=JoinType.LEFT_OUTER))
        final.joins = [
            *joins,
            replace(join, join_type=JoinType.RIGHT_OUTER, condition=where),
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
        # a count one body reads off another is a key there, NULL over no rows
        lineage = lineage.content.lineage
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


def _null_filtered_bodies(final: CTE) -> None:
    """A one-row body's count is a key of the select reading it: where a WHERE
    drops the body's row, NULL beside a total, not a count of no rows."""
    filtered = {
        p.name
        for p in final.parent_ctes
        if isinstance(p, CTE) and p.condition is not None and not totals_by_all(p)
    }
    final.zero_filled -= {
        c.address
        for c in final.output_columns
        if isinstance(c.lineage, BuildRowsetItem)
        and set(final.source_map.get(c.address, ())) <= filtered
    }


def _hold_having(final: CTE, statement: BuildSelectLineage) -> None:
    """Take the atoms no WHERE wrote off the final's condition: a HAVING's
    filter the completed rows, the total's own included."""
    condition = final.condition
    if statement.having_clause is None or condition is None:
        return
    where = statement.where_clause
    authored = decompose_condition(where.conditional) if where is not None else []
    atoms = decompose_condition(condition)
    final.completed_atoms = [a for a in atoms if a not in authored]
    final.condition = combine_condition_atoms(
        [a for a in atoms if a not in final.completed_atoms]
    )


def _mark_pushed_having(
    ctes: list[CTE | UnionCTE], final: CTE, statement: BuildSelectLineage
) -> None:
    """A HAVING atom pushed below the final still filters completed rows."""
    if statement.having_clause is None:
        return
    where = statement.where_clause
    authored = decompose_condition(where.conditional) if where is not None else []
    having = [
        a
        for a in decompose_condition(statement.having_clause.conditional)
        if a not in authored
    ]
    for cte in ctes:
        if isinstance(cte, CTE) and cte is not final and cte.condition is not None:
            cte.completed_atoms = [
                a for a in decompose_condition(cte.condition) if a in having
            ]


def _filters_itself(total: CTE) -> bool:
    """Its condition reads its own aggregates, so may drop its one row; one
    over its input rows cannot."""
    own = {
        c.address
        for c in total.output_columns
        if c.is_aggregate and not total.source_map.get(c.address)
    }
    return total.condition is not None and any(
        c.address in own for c in total.condition.concept_arguments
    )


def _total_below(cte: CTE, read: set[str], seen: set[str]) -> CTE | None:
    """The nearest one-row total under `cte` holding one of `read`."""
    parents = [p for p in cte.parent_ctes if isinstance(p, CTE) and p.name not in seen]
    seen |= {p.name for p in parents}
    for parent in parents:
        if (
            not parent.grain.components
            and any(c.address in read for c in _visible(parent))
            and not _filters_itself(parent)
            and totals_by_all(parent)
        ):
            return parent
    return next(
        (t for p in parents if (t := _total_below(p, read, seen)) is not None), None
    )


def hold_totals(statement: BuildSelectLineage) -> BuildSelectLineage:
    """A value a rowset's body writes over a total and a row (`(count(x) by *) +
    x`) has the total's row over no rows, as the total selected beside it
    would: that total is selected, hidden."""
    values = [c for c in _shown(statement) if _row_over_total(c)]
    if not values or not _having_admits_padding(statement):
        return statement
    held = {c.address for c in statement.output_components}
    totals = {
        t.address: t for c in values for t in _totals_of(c) if t.address not in held
    }
    if not totals:
        return statement
    return replace(
        statement,
        selection=[*statement.selection, *totals.values()],
        hidden_components=statement.hidden_components | set(totals),
    )


def body_row_holder(body: BuildSelectLineage) -> ConceptRef | int | None:
    """What a total held for a rowset's body reads, so that the body's plan has
    the row its one-row values pad (`hold_total`): a literal for constants, and
    a row of the select for totals over literals under a stored scalar's
    condition. None where a column of the body keeps the row already."""
    if pads_body_constants(body):
        return 1
    totals = [t for c in _shown(body) for t in _totals_of(c)]
    where = body.where_clause
    if (
        not totals
        or where is None
        or not where.conditional.row_arguments
        or not _having_admits_padding(body)
        or not all(isinstance(t.lineage, BuildAggregateWrapper) for t in totals)
        or any(_reads_rows(t, set()) for t in totals)
        or not all(
            _reads_stored_scalar(c, set()) for c in where.conditional.row_arguments
        )
    ):
        return None
    return next(
        (
            ConceptRef(address=c.address, datatype=c.datatype)
            for c in _shown(body)
            if c.granularity != Granularity.SINGLE_ROW
            and c.derivation == Derivation.ROOT
        ),
        None,
    )


def _reads_rows(concept: BuildConcept, seen: set[str]) -> bool:
    if concept.address in seen or concept.address == ALL_ROWS_ADDRESS:
        return False
    seen.add(concept.address)
    if concept.lineage is None:
        return concept.derivation == Derivation.ROOT
    return any(_reads_rows(a, seen) for a in concept.lineage.concept_arguments)


def pads_body_constants(body: BuildSelectLineage) -> bool:
    """A rowset's body pairs constants with rows, and shows no other one-row
    value to keep its row."""
    shown = _shown(body)
    return (
        statement_pads(body)
        and _constants_beside_rows(shown)
        and all(
            c.granularity != Granularity.SINGLE_ROW or computed_constant(c)
            for c in shown
        )
    )


def hold_total(
    select: SelectLineage, over: ConceptRef | int, environment: Environment
) -> SelectLineage:
    """The body with a one-row column of its own, hidden: its constants render
    in the reader, which leaves nothing in the body's plan to keep their row
    over an empty source. A total over a literal reads no source."""
    held = arbitrary_to_concept(
        AggregateWrapper(
            function=FunctionFactory(environment).create_function(
                [over], FunctionType.MAX
            ),
            by=[environment.concepts[ALL_ROWS_ADDRESS].reference],
        ),
        environment,
    )
    return replace(
        select,
        selection=[*select.selection, held.reference],
        hidden_components=select.hidden_components | {held.address},
        local_concepts={**select.local_concepts, held.address: held},
    )


def _totals_of(concept: BuildConcept) -> list[BuildConcept]:
    if concept.granularity == Granularity.SINGLE_ROW:
        return [concept] if concept.grain.total else []
    if not isinstance(concept.lineage, BuildFunction):
        return []
    return [t for a in concept.lineage.concept_arguments for t in _totals_of(a)]


def _pushed_having(final: CTE, statement: BuildSelectLineage) -> list[BoolExpr]:
    """The HAVING atoms a CTE below the final filters on: a row padded in the
    final is tested on them there."""
    if statement.having_clause is None:
        return []
    held = decompose_condition(final.condition) if final.condition is not None else []
    return [
        a
        for a in decompose_condition(statement.having_clause.conditional)
        if a not in held
    ]


def _own_count(concept: BuildConcept) -> bool:
    return isinstance(concept.lineage, BuildAggregateWrapper) and _count_of(concept)


def _counts_in(expr: Any) -> list[BuildConcept]:
    if isinstance(expr, BuildConcept):
        if expr.granularity == Granularity.SINGLE_ROW:
            return []
        return [expr] if _own_count(expr) else _counts_in(expr.lineage)
    if isinstance(expr, BuildParenthetical):
        return _counts_in(expr.content)
    if isinstance(expr, BuildFunction):
        return [c for a in expr.arguments for c in _counts_in(a)]
    return []


def _row_sides(cte: CTE, padded: list[CTE]) -> list[CTE | UnionCTE] | None:
    """The CTEs the rows beside `padded` are read from, or None if they come
    from a table read here."""
    sides = [j.right for j in cte.joins if isinstance(j, Join)]
    base = next((p for p in cte.parent_ctes if p.name == cte.base_name), None)
    if base is None or len(sides) != len(cte.joins):
        return None
    return [
        s
        for s in [base, *sides]
        if not any(s is t for t in padded)
        and (s.grain.components or not _one_row_cte(s))
    ]


def _one_row_cte(cte: CTE | UnionCTE) -> bool:
    return isinstance(cte, CTE) and all(
        c.granularity == Granularity.SINGLE_ROW for c in _visible(cte)
    )


def _read_below(cte: CTE) -> list[BuildConcept]:
    """The values `cte` reads off another CTE, for a column or inside one."""
    out: list[BuildConcept] = []
    seen: set[str] = set()
    stack = list(cte.output_columns)
    while stack:
        concept = stack.pop()
        if concept.address in seen:
            continue
        seen.add(concept.address)
        if cte.source_map.get(concept.address):
            out.append(concept)
        elif concept.lineage is not None:
            stack += concept.lineage.concept_arguments
    return out


def _over_aggregate(concept: BuildConcept) -> bool:
    if concept.derivation == Derivation.AGGREGATE:
        return True
    return (
        concept.derivation == Derivation.BASIC
        and concept.lineage is not None
        and any(_over_aggregate(a) for a in concept.lineage.concept_arguments)
    )


def _mark_rows(side: CTE) -> None:
    """Mark `side`'s rows, but not the one it pads beside a total itself: that
    one takes the marks of the rows it reads."""
    side.marks_rows = True
    padded = _padded_totals(side) + _padded_base(side)
    if side.row_marks or not padded or side.group_to_grain:
        return
    below = _row_sides(side, padded)
    if not below or not all(isinstance(s, CTE) for s in below):
        return
    for s in below:
        assert isinstance(s, CTE)
        _mark_rows(s)
    side.row_marks = sorted(s.name for s in below)


def _null_keys(cte: CTE, grain: set[str]) -> set[str]:
    """The columns of `cte` that are a key of `grain`, NULL on the padded row; a
    value over an aggregate or the total, or one computed from other shown
    columns, is no key."""
    return {
        c.address
        for c in cte.output_columns
        if c.address in grain
        and not _over_aggregate(c)
        and not c.grain.total
        and not _of_shown(c, cte)
    }


def _of_shown(concept: BuildConcept, cte: CTE) -> bool:
    if concept.derivation != Derivation.BASIC or concept.lineage is None:
        return False
    args = {a.address for a in concept.lineage.concept_arguments}
    return bool(args) and args <= {c.address for c in cte.output_columns}


def _ranked_here(cte: CTE) -> dict[str, Any]:
    """The ranks `cte` computes, for a column or inside one: a row padded over
    no rows has no place among them."""
    out: dict[str, Any] = {}
    seen: set[str] = set()
    stack = list(cte.output_columns)
    while stack:
        concept = stack.pop()
        if concept.address in seen or cte.source_map.get(concept.address):
            continue
        seen.add(concept.address)
        if isinstance(concept.lineage, BuildNumberingWindowItem):
            out[concept.address] = typed_null(concept.datatype)
        elif concept.lineage is not None:
            stack += concept.lineage.concept_arguments
    return out


def _null_ranks_off_base(cte: CTE) -> None:
    """The ranks of a CTE that reads its rows from a table itself: the table's
    rows are marked in its FROM."""
    ranked = _ranked_here(cte)
    if ranked and cte.render_from_clause:
        cte.marks_base = True
        cte.row_marks = [cte.base_alias]
        cte.padded_values = {**cte.padded_values, **ranked}


def _values_beside_total(cte: CTE, padded: list[CTE]) -> None:
    """Each value read off the rows is evaluated for the padded row, which the
    rows' CTEs do not hold: they mark theirs, and a row with no mark is it."""
    if not padded:
        return
    sides = _row_sides(cte, padded)
    if sides is None:
        _null_ranks_off_base(cte)
        return
    if not sides or not all(isinstance(s, CTE) for s in sides) or cte.rollup_concepts:
        return
    names = {s.name for s in sides}
    keys = _null_keys(cte, cte.grain.components)
    held = {a for a, read in cte.source_map.items() if read and not names & set(read)}
    values = _ranked_here(cte)
    for concept in _read_below(cte):
        if concept.address in held or not names & set(cte.source_map[concept.address]):
            continue
        if concept.address in keys:
            if concept.address in cte.zero_filled:
                values[concept.address] = typed_null(concept.datatype)
            continue
        try:
            value = on_padded_row(concept, held)
        except UnknownOnPadding:
            continue
        if not is_null(value):
            values[concept.address] = value
    if not values:
        return
    for side in sides:
        assert isinstance(side, CTE)
        _mark_rows(side)
    cte.row_marks = sorted(names)
    cte.padded_values = {**cte.padded_values, **values}


def _joined_parents(cte: CTE) -> list[CTE]:
    """The CTEs `cte` selects from: none only an existence test reads."""
    joined = {j.right.name for j in cte.joins if isinstance(j, Join)}
    return [
        p
        for p in cte.parent_ctes
        if isinstance(p, CTE) and p.name in joined | {cte.base_name}
    ]


def _row_sources(cte: CTE) -> list[CTE]:
    """The CTEs `cte` selects its rows from: no rowset's, whose filters are
    its own."""
    return [
        p
        for p in _joined_parents(cte)
        if all(c.derivation != Derivation.ROWSET for c in p.output_columns)
    ]


def _retest_having(final: CTE, statement: BuildSelectLineage) -> None:
    """A HAVING the final tests on its completed rows filters none below it:
    rows it empties there would read as no rows kept, and pad."""
    if statement.having_clause is None:
        return
    having = decompose_condition(statement.having_clause.conditional)
    tested = [a for a in final.completed_atoms if a in having]
    seen: set[str] = set()
    stack = _row_sources(final)
    while stack:
        cte = stack.pop()
        if cte.name in seen:
            continue
        seen.add(cte.name)
        stack.extend(_row_sources(cte))
        if cte.condition is not None:
            cte.condition = combine_condition_atoms(
                [a for a in decompose_condition(cte.condition) if a not in tested]
            )


def _operands(
    concept: BuildConcept, side: CTE, totals: set[str]
) -> list[BuildConcept] | None:
    """What a value over a total reads off `side`'s own sources, or None if
    it reads something neither holds."""
    if concept.address in totals or concept.derivation == Derivation.CONSTANT:
        return []
    if side.source_map.get(concept.address):
        held = any(
            p.name in side.source_map[concept.address]
            and any(c.address == concept.address for c in _visible(p))
            for p in side.parent_ctes
            if isinstance(p, CTE)
        )
        return [concept] if held else None
    if side.group_to_grain and isinstance(concept.lineage, BuildAggregateWrapper):
        return None if lineage_reads_any([concept], totals) else [concept]
    if concept.derivation != Derivation.BASIC or concept.lineage is None:
        return None
    out: list[BuildConcept] = []
    for argument in concept.lineage.concept_arguments:
        read = _operands(argument, side, totals)
        if read is None:
            return None
        out += read
    return out


def _total_joined_above(
    ctes: list[CTE | UnionCTE], side: CTE, total: CTE, seen: set[str]
) -> None:
    """`side` joins the total in place of the row CTE under it that computes a
    value over it for `side` to pass on."""
    if (
        side.name in seen
        or side.group_to_grain
        or any(
            not isinstance(j, Join) or j.join_type != JoinType.INNER or j.condition
            for j in side.joins
        )
        or any(p is total for p in side.parent_ctes)
    ):
        return
    seen.add(side.name)
    for below in _row_sources(side):
        _total_joined_above(ctes, below, total, seen)
        if _compute_beside_total(ctes, side, below, total):
            side.parent_ctes = assume_unique([*side.parent_ctes, total])
            side.joins = [*side.joins, Join(right=total, join_type=JoinType.INNER)]
            return


def _compute_beside_total(
    ctes: list[CTE | UnionCTE], final: CTE, side: CTE, total: CTE
) -> bool:
    """The final joins the total, so a value over it is computed there, and
    the row CTE that joined it for that alone does not."""
    joins = [j for j in side.joins if isinstance(j, Join) and j.right is total]
    if (
        len(joins) != 1
        or not _on_nothing(joins[0])
        or joins[0].condition is not None
        or side.base_name == total.name
        or side.order_by is not None
        or any(
            isinstance(c, UnionCTE) or side in c.parent_ctes
            for c in ctes
            if c is not final
        )
    ):
        return False
    # what the total holds for the rows, its gate's value passed on too
    totals = {c.address for c in _visible(total)} | {
        a for a in side.hidden_concepts if side.source_map.get(a) == [total.name]
    }
    tested = side.condition.concept_arguments if side.condition is not None else []
    held = {c.address for c in tested}
    over = []
    operands: list[BuildConcept] = []
    for concept in side.output_columns:
        if concept.address in totals:
            over.append(concept.address)
            continue
        if side.source_map.get(concept.address) or not lineage_reads_any(
            [concept], totals
        ):
            continue
        if concept.address in side.hidden_concepts:
            over.append(concept.address)
            continue
        read = _operands(concept, side, totals)
        if read is None:
            return False
        # a grouped side's keys stay as they are
        if side.group_to_grain and any(
            c not in side.output_columns
            and not isinstance(c.lineage, BuildAggregateWrapper)
            for c in read
        ):
            return False
        over.append(concept.address)
        operands += read
    if not over or held & (totals | set(over)):
        return False
    side.output_columns = assume_unique(
        [c for c in side.output_columns if c.address not in over]
    )
    for operand in operands:
        append_new(side.output_columns, operand)
        final.source_map[operand.address] = [side.name]
    side.hidden_concepts = side.hidden_concepts - {c.address for c in operands}
    for address in totals:
        final.source_map[address] = [total.name]
    for address in set(over) - totals:
        final.source_map[address] = []
    side.joins = [j for j in side.joins if j is not joins[0]]
    side.parent_ctes = assume_unique([p for p in side.parent_ctes if p is not total])
    for address in totals:
        side.source_map.pop(address, None)
    return True


def _complete_bodies(ctes: list[CTE | UnionCTE], havings: list[_BodyHaving]) -> None:
    """A rowset body's HAVING filters its completed rows as the statement's
    does: beside the body's padded total, never the rows under it."""
    for cte in ctes:
        if not isinstance(cte, CTE) or not _padded_totals(cte):
            continue
        held = decompose_condition(cte.condition) if cte.condition is not None else []
        atoms = [a for a in held if any(h.holds(a) for h in havings)]
        available = {a for a, names in cte.source_map.items() if names} | {
            c.address for c in cte.output_columns
        }
        seen: set[str] = set()
        stack = _row_sources(cte)
        while stack:
            below = stack.pop()
            if below.name in seen:
                continue
            seen.add(below.name)
            stack.extend(_row_sources(below))
            if below.condition is None:
                continue
            kept = decompose_condition(below.condition)
            moved = [
                a
                for a in kept
                if any(h.holds(a) for h in havings)
                and {c.address for c in a.row_arguments} <= available
            ]
            below.condition = combine_condition_atoms(
                [a for a in kept if a not in moved]
            )
            atoms += [a for a in moved if a not in atoms]
        if atoms:
            cte.condition = combine_condition_atoms(
                [*held, *(a for a in atoms if a not in held)]
            )
            cte.completed_atoms = [
                *cte.completed_atoms,
                *(a for a in atoms if a not in cte.completed_atoms),
            ]


def _join_totals_once(ctes: list[CTE | UnionCTE]) -> None:
    """A rowset body's CTE pads its total as the final does."""
    for cte in ctes:
        if isinstance(cte, CTE):
            for total in _padded_totals(cte):
                for side in _row_sources(cte):
                    if side is not total:
                        _compute_beside_total(ctes, cte, side, total)


def _keep_padded_base(cte: CTE) -> None:
    """A body's rows beside its total, matched to a value computed off those
    same rows: every row matches but the padded one, which LEFT keeps."""
    base = next((p for p in cte.parent_ctes if p.name == cte.base_name), None)
    if not isinstance(base, CTE) or cte.condition is not None:
        return
    totals = _padded_totals(base)
    rows = {j.name for j in _row_sources(base)} - {t.name for t in totals}
    if not totals or not base.grain.components:
        return
    for join in cte.joins:
        if (
            isinstance(join, Join)
            and join.join_type == JoinType.INNER
            and isinstance(join.right, CTE)
            and not join.right.condition
            and join.pairs
            and {s.name for s in _row_sources(join.right)} == rows
        ):
            join.join_type = JoinType.LEFT_OUTER


def _gates_under(cte: CTE, seen: set[str]) -> list[CTE]:
    """The one-row CTEs that keep every row `cte` reads or none."""
    if cte.name in seen:
        return []
    seen.add(cte.name)
    out = _gates(cte)
    for parent in _row_sources(cte):
        out += [g for g in _gates_under(parent, seen) if g not in out]
    return out


def _gate_beside_total(final: CTE, total: CTE) -> None:
    """The total's row outlives a gate that fails, so the rows beside it join
    the gate themselves."""
    sides = [s for s in _row_sources(final) if s is not total]
    for gate in _gates_under(total, set()):
        if gate in sides or any(_reads_cte(s, gate.name, set()) for s in sides):
            continue
        final.parent_ctes = assume_unique([*final.parent_ctes, gate])
        final.joins = [
            *final.joins[:-1],
            Join(right=gate, join_type=JoinType.INNER),
            final.joins[-1],
        ]


def _computes_total(cte: CTE) -> bool:
    """A total `cte` aggregates itself: its WHERE filters what the total reads."""
    read = {c.address for p in cte.parent_ctes for c in p.output_columns}
    return any(
        isinstance(c.lineage, BuildAggregateWrapper)
        and _own_total(c)
        and c.address not in read
        for c in _visible(cte)
    )


def _own_total(concept: BuildConcept) -> bool:
    return concept.granularity == Granularity.SINGLE_ROW and concept.grain.total


def _crosses_total(side: CTE) -> bool:
    """Rows cross-joined with a total, for a value over both: none where the
    WHERE keeps no row."""
    return bool(side.grain.components) and any(
        isinstance(j, Join)
        and j.join_type == JoinType.INNER
        and _on_nothing(j)
        and isinstance(j.right, CTE)
        and _gated_total(j.right)
        for j in side.joins
    )


def _loses_total(final: CTE, statement: BuildSelectLineage) -> bool:
    """A total the select shows is joined as a lookup, or below a join or a
    WHERE the final tests, either of which drops its row."""
    if _padded_totals(final) or not any(_own_total(c) for c in _shown(statement)):
        return False
    if not any(c.granularity != Granularity.SINGLE_ROW for c in _visible(final)):
        return False
    where = final.condition
    if where is not None and _one_row(where):
        origins = {_one_row_origin(final, c.address, "") for c in where.row_arguments}
        # a gate read off two one-row CTEs has no one join to move to
        if len(origins) > 1:
            return False
    lookups = [
        j
        for j in final.joins
        if isinstance(j, Join)
        and _on_nothing(j)
        and j.join_type == JoinType.LEFT_OUTER
        and totals_by_all(j.right)
    ]
    below = any(
        _padded_totals(s) or _crosses_total(s) for s in _row_sources(final)
    ) and any(
        isinstance(j, Join)
        and (
            j.join_type == JoinType.INNER
            or (j.join_type == JoinType.LEFT_OUTER and not _on_nothing(j))
        )
        for j in final.joins
    )
    return bool(lookups) or below


def _reads_padded(atom: BoolExpr, cte: CTE) -> bool:
    """The atom tests a total padded here, as only a completed row holds it."""
    totals = _padded_totals(cte)
    computed = {
        c.address
        for t in totals
        for c in t.output_columns
        if isinstance(c.lineage, BuildAggregateWrapper)
        and not t.source_map.get(c.address)
    }
    return any(body_column(c).address in computed for c in atom.concept_arguments)


def _hold_completed(cte: CTE, havings: list[_BodyHaving]) -> None:
    """A body's HAVING, or a reader's filter folded into the body, tests its
    completed rows."""
    atoms = decompose_condition(cte.condition) if cte.condition is not None else []
    read = [a for a in atoms if _reads_padded(a, cte) or _all_having(a, havings)]
    if read:
        cte.completed_atoms = [*cte.completed_atoms, *read]
        cte.condition = combine_condition_atoms([a for a in atoms if a not in read])


def _gates_on(reader: CTE, total: CTE) -> tuple[set[str], set[str]]:
    """What keeps all of `reader`'s rows beside `total` or none."""
    atoms = decompose_condition(reader.condition) if reader.condition else []
    sides = [one_row_side(j) for j in reader.joins]
    return {str(a) for a in atoms if _one_row(a)}, {
        s.name for s in sides if s is not None and s is not total
    }


def _read_from(reader: CTE, old: CTE, new: CTE) -> None:
    """`reader` reads `new` in place of `old`."""
    reader.parent_ctes = assume_unique(
        [new if p is old else p for p in reader.parent_ctes]
    )
    reader.joins = [
        replace(j, right=new) if isinstance(j, Join) and j.right is old else j
        for j in reader.joins
    ]
    reader.source_map = {
        a: list(dict.fromkeys(new.name if n == old.name else n for n in names))
        for a, names in reader.source_map.items()
    }


def _own_copy(total: CTE, readers: list[CTE]) -> CTE:
    """`total` for `readers` alone."""
    copy = replace(
        total,
        name=f"{total.name}_{readers[0].name}",
        source_map=dict(total.source_map),
        parent_ctes=assume_unique(list(total.parent_ctes)),
        joins=list(total.joins),
        hidden_concepts=set(total.hidden_concepts),
    )
    for reader in readers:
        _read_from(reader, total, copy)
    return copy


def _by_body(readers: list[CTE]) -> list[list[CTE]]:
    """CTEs grouped with those they read: one body's, or a body and its
    reader's."""
    groups: list[list[CTE]] = []
    for reader in readers:
        related = [
            g
            for g in groups
            if any(
                _reads_cte(reader, c.name, set()) or _reads_cte(c, reader.name, set())
                for c in g
            )
        ]
        groups = [g for g in groups if all(g is not r for r in related)]
        groups.append([*(c for g in related for c in g), reader])
    return groups


def _keep_read(total: CTE, readers: list[CTE]) -> None:
    total.output_columns = assume_unique(
        [
            c
            for c in total.output_columns
            if any(total.name in r.source_map.get(c.address, []) for r in readers)
        ]
    )


def _split_shared_totals(ctes: list[CTE | UnionCTE], columns: set[str]) -> None:
    """One CTE computing the totals of two bodies cannot be filtered by the
    WHERE of each: bodies gated differently read their own. One no body
    shows (`columns`) is only a gate, filtered by none."""
    for total in list(ctes):
        if not isinstance(total, CTE) or not _computes_total(total):
            continue
        readers = [
            c
            for c in ctes
            if isinstance(c, CTE)
            and any(isinstance(j, Join) and j.right is total for j in c.joins)
        ]
        if len(readers) != sum(total in c.parent_ctes for c in ctes) or not (
            columns & {c.address for c in _visible(total)}
        ):
            continue
        groups: list[tuple[list[tuple[set[str], set[str]]], list[CTE]]] = []
        for body in _by_body(readers):
            gates = [_gates_on(r, total) for r in body]
            same = next((g for held, g in groups if held == gates), None)
            if same is None:
                groups.append((gates, list(body)))
            else:
                same += body
        if len(groups) < 2:
            continue
        for _, body in groups[1:]:
            copy = _own_copy(total, body)
            _keep_read(copy, body)
            ctes.insert(ctes.index(total) + 1, copy)
        _keep_read(total, groups[0][1])


def _body_columns(statement: BuildSelectLineage) -> set[str]:
    """The columns of the rowset bodies the statement reads, and what they are
    computed from."""
    columns: set[str] = set()
    seen: set[tuple[str, bool]] = set()
    where = statement.where_clause
    reads = [*statement.output_components, *(where.concept_arguments if where else [])]
    stack = [(c, False) for c in reads]
    while stack:
        concept, in_body = stack.pop()
        if (concept.address, in_body) in seen:
            continue
        seen.add((concept.address, in_body))
        if in_body:
            columns.add(concept.address)
        if isinstance(concept.lineage, BuildRowsetItem):
            stack.append((concept.lineage.content, True))
        elif concept.lineage is not None:
            stack += [(c, in_body) for c in concept.lineage.concept_arguments]
    return columns


def _gate_bodies(
    ctes: list[CTE | UnionCTE],
    final: CTE,
    statement: BuildSelectLineage,
    pads: bool,
    havings: list[_BodyHaving],
) -> None:
    """A rowset body's one-row WHERE gates its padded total as a select's
    does. One the reader wrote on a body folded into the final is a filter of
    the body's rows, the total's among them."""
    columns = _body_columns(statement)
    for cte in list(ctes):
        if not isinstance(cte, CTE) or not _padded_totals(cte):
            continue
        totals = {c.address for t in _padded_totals(cte) for c in _visible(t)}
        if pads and not columns & totals:
            continue
        if cte is not final or not (pads or statement.where_clause):
            _hold_completed(cte, havings)
            gate_beside_total(cte, ctes, {c.address for c in _visible(cte)})
            _restore_having(cte)


def _values_over_total(statement: BuildSelectLineage) -> list[BuildConcept]:
    return [c for c in _shown(statement) if _row_over_total(c) or _own_total(c)]


def _pad_bodies(ctes: list[CTE | UnionCTE], final: CTE, own_filter: bool) -> None:
    """A rowset body's value over a total and a row is padded where the body
    ends: the last CTE to hold it. A filter of the reader's on one folded into
    the final is no body's."""
    bodies: dict[str, dict[str, BuildConcept]] = {}
    for cte in ctes:
        for c in cte.output_columns:
            if isinstance(c.lineage, BuildRowsetItem) and _row_over_total(
                c.lineage.content
            ):
                select = c.lineage.rowset.select
                if (
                    isinstance(select, SelectLineage)
                    and select.having_clause is None
                    and select.limit is None
                ):
                    held = bodies.setdefault(c.lineage.rowset.name, {})
                    held[c.lineage.content.address] = c.lineage.content
    for values in bodies.values():
        ends = [
            c
            for c in ctes
            if isinstance(c, CTE) and values.keys() <= {v.address for v in _visible(c)}
        ]
        if not ends or (ends[-1] is final and own_filter):
            continue
        end = ends[-1]
        shown = values.keys() | {
            c.lineage.content.address
            for c in _visible(end)
            if isinstance(c.lineage, BuildRowsetItem)
        }
        _pad_over_total(ctes, end, None, list(values.values()), shown)


def _filter_total(
    ctes: list[CTE | UnionCTE], final: CTE, total: CTE, where: BoolExpr | None
) -> None:
    """The one-row atoms of a WHERE moved onto the total's join filter what
    the total reads too: over a gate that fails it is a total over none."""
    for atom in decompose_condition(where) if where is not None else []:
        if not _one_row(atom):
            continue
        origins = {
            _one_row_origin(final, c.address, total.name) for c in atom.row_arguments
        }
        parent = next((c for c in ctes if c.name in origins), None)
        if len(origins) != 1 or parent is None:
            continue
        host = _gate_host(total, parent.name, set())
        if host is None:
            continue
        held = decompose_condition(host.condition) if host.condition else []
        if atom in held:
            continue
        host.condition = combine_condition_atoms([*held, atom])
        for c in atom.row_arguments:
            host.source_map[c.address] = [parent.name]


def _rebase_on_rows(final: CTE, total: CTE) -> bool:
    """`t JOIN A on 1=1` is `A JOIN t on 1=1`: the final reads from its rows,
    so the total can join last whichever side the plan read it from."""
    first = final.joins[0] if final.joins else None
    if (
        not isinstance(first, Join)
        or not _on_nothing(first)
        or first.join_type not in (JoinType.INNER, JoinType.FULL)
        or not isinstance(first.right, CTE)
        or any(
            isinstance(j, Join)
            and (
                (j.left is total and not _on_nothing(j))
                or any(p.node is total for p in j.pairs)
            )
            for j in final.joins
        )
    ):
        return False
    final.base_name_override = final.base_alias_override = first.right.name
    final.joins = [*final.joins[1:], replace(first, left=None, right=total)]
    return True


def _lift_totals(ctes: list[CTE | UnionCTE], final: CTE) -> None:
    """Beside a total the final keeps, one joined below it is on every row too
    only where the final joins it itself."""
    if not _padded_totals(final):
        return
    for side in _row_sources(final):
        for total in _padded_totals(side):
            if any(p is total for p in final.parent_ctes) or not _compute_beside_total(
                ctes, final, side, total
            ):
                continue
            final.parent_ctes = assume_unique([*final.parent_ctes, total])
            final.joins = [
                *final.joins,
                Join(right=total, join_type=JoinType.FULL),
            ]


def _pad_over_total(
    ctes: list[CTE | UnionCTE],
    final: CTE,
    statement: BuildSelectLineage | None,
    values: list[BuildConcept],
    shown: set[str],
) -> None:
    """A value the select writes over a total and a row (`(count(x) by *) +
    x`) has the total's row over no rows: the final's rows join the total
    last, `A RIGHT JOIN t ON w`, on the WHERE left there. `statement` is
    None for a rowset's body, planned with no HAVING of its own."""
    if (
        final.semi_join_filters
        or not values
        or (statement is not None and not _having_admits_padding(statement))
    ):
        return
    _ungroup_total(final, ctes, shown)
    pushed = _pushed_having(final, statement) if statement is not None else []
    if any(
        not final.source_map.get(c.address) for a in pushed for c in a.row_arguments
    ):
        return
    total = _total_below(
        final, {t.address for c in values for t in _totals_of(c)}, set()
    )
    if total is None or (
        total.name == final.base_name and not _rebase_on_rows(final, total)
    ):
        return
    held = [j for j in final.joins if isinstance(j, Join) and j.right is total]
    joins = [j for j in final.joins if not any(j is h for h in held)]
    if len(final.joins) - len(joins) > 1 or any(
        _on_nothing(j) is False and j.right is total
        for j in final.joins
        if isinstance(j, Join)
    ):
        return
    if statement is not None:
        _hold_having(final, statement)
    _filter_total(ctes, final, total, final.condition)
    final.completed_atoms = [*final.completed_atoms, *pushed]
    if all(p.name != total.name for p in final.parent_ctes):
        final.parent_ctes = assume_unique([*final.parent_ctes, total])
    final.joins = [
        *joins,
        Join(
            right=total,
            join_type=JoinType.RIGHT_OUTER,
            condition=(held[0].condition if held else None) or final.condition,
        ),
    ]
    final.condition = None
    final.zero_filled = final.zero_filled | {
        c.address
        for c in _visible(final)
        if c.granularity != Granularity.SINGLE_ROW and _own_count(c)
    }
    for c in _visible(total):
        final.source_map[c.address] = [total.name]
    if statement is not None:
        _restore_having(final)
        _retest_having(final, statement)
    for side in _row_sources(final):
        if side is not total:
            _total_joined_above(ctes, side, total, set())
            _compute_beside_total(ctes, final, side, total)
    _gate_beside_total(final, total)
    _gate_totals(final, ctes)
    if total.condition is None:
        _drop_one_row_keys(total, final, ctes, shown)
    else:
        gate_beside_total(final, ctes, shown)


def _restore_having(final: CTE) -> None:
    if final.completed_atoms:
        rest = decompose_condition(final.condition) if final.condition else []
        final.condition = combine_condition_atoms([*rest, *final.completed_atoms])


def one_row_side(join: Join | UnnestJoin) -> CTE | None:
    if not _on_nothing(join) or not isinstance(join, Join):
        return None
    side = join.right
    if (
        isinstance(side, CTE)
        and not side.grain.components
        and all(c.granularity == Granularity.SINGLE_ROW for c in _visible(side))
    ):
        return side
    return None


def scalar_side(join: Join | UnnestJoin) -> bool:
    """A join on nothing to stored scalars alone: one row, whatever the rest."""
    side = one_row_side(join)
    return side is not None and all(
        _reads_stored_scalar(c, set()) and not c.aggregate_lineage and not c.grain.total
        for c in _visible(side)
    )


def past_total(join: Join | UnnestJoin) -> bool:
    """One row beside every row, a padded total's too: a stored scalar, or a
    LEFT joined value over a total."""
    return scalar_side(join) or (
        isinstance(join, Join)
        and join.join_type == JoinType.LEFT_OUTER
        and one_row_side(join) is not None
    )


def _drop_scalar_literals(ctes: list[CTE | UnionCTE]) -> None:
    """`WHERE 1 = 0` keeps no row, yet a scalar beside a total is on the row
    that is left: the total holds the test."""
    for side in ctes:
        if (
            not isinstance(side, CTE)
            or side.condition is None
            or not scalar_side(Join(right=side, join_type=JoinType.INNER))
        ):
            continue
        readers = _scalar_readers(side, ctes)
        if readers and all(_padding_sides(r) for r in readers):
            atoms = decompose_condition(side.condition)
            side.condition = combine_condition_atoms(
                [a for a in atoms if a.concept_arguments]
            )


def _scalar_readers(side: CTE, ctes: list[CTE | UnionCTE]) -> list[CTE]:
    """The CTEs reading `side`'s scalars beside anything else."""
    readers = []
    for cte in ctes:
        if isinstance(cte, CTE) and any(p is side for p in cte.parent_ctes):
            passes = scalar_side(Join(right=cte, join_type=JoinType.INNER))
            readers += _scalar_readers(cte, ctes) if passes else [cte]
    return readers


def _scalars_last(final: CTE) -> None:
    """Stored scalars join after a padded total, whose join decides which of
    the rows beside it are kept: `A FULL JOIN s FULL JOIN t` with A's rows
    rejected later would lose `s` with them."""
    scalars = [
        j
        for j in final.joins
        if isinstance(j, Join)
        and j.join_type == JoinType.FULL
        and scalar_side(j)
        and j.right.name != final.base_name
    ]
    totals = [
        j
        for j in final.joins
        if isinstance(j, Join)
        and j.join_type in (JoinType.FULL, JoinType.RIGHT_OUTER)
        and not j.pairs
        and isinstance(j.right, CTE)
        and totals_by_all(j.right)
    ]
    if not scalars or not totals:
        return
    names = {j.right.name for j in scalars}
    read = [
        c
        for j in final.joins
        if isinstance(j, Join) and j.condition is not None
        for c in j.condition.concept_arguments
    ]
    if any(names & set(final.source_map.get(c.address, [])) for c in read):
        return
    final.joins = [
        *(j for j in final.joins if not any(j is s for s in scalars)),
        *(replace(s, join_type=JoinType.INNER) for s in scalars),
    ]


def _padding_sides(cte: CTE) -> list[CTE]:
    """The one-row sides whose row `cte` keeps beside none of its own: totals,
    and values over them and stored scalars."""
    return [
        j.right
        for j in cte.joins
        if isinstance(j, Join)
        and j.join_type in (JoinType.FULL, JoinType.RIGHT_OUTER)
        and not j.pairs
        and not j.concepts
        and isinstance(j.right, CTE)
        and not j.right.grain.components
        and any(c.grain.total for c in _visible(j.right))
        and all(
            c.grain.total or c.granularity == Granularity.SINGLE_ROW
            for c in _visible(j.right)
        )
    ]


def _gating_scalars(cte: CTE) -> list[CTE]:
    """The one-row sides whose row `cte` keeps where a WHERE keeps no row
    beside them (`_gate_on_scalar`)."""
    return [
        j.right
        for j in cte.joins
        if isinstance(j, Join)
        and j.join_type == JoinType.RIGHT_OUTER
        and scalar_side(replace(j, condition=None))
        and isinstance(j.right, CTE)
    ]


def tested_sources(
    cte: CTE, joins: list[Join | UnnestJoin], where: BoolExpr | None
) -> set[str]:
    """The CTEs a WHERE or a join of `cte` tests a value of."""
    tests = [where, *(j.condition for j in joins if isinstance(j, Join))]
    tables = {cte.resolve_render_alias(p.name): p.name for p in cte.inlined_parents}
    return {
        tables.get(name, name)
        for test in tests
        if test is not None
        for c in test.concept_arguments
        for name in cte.source_map.get(c.address, [])
    }


def _always_a_row(total: CTE) -> bool:
    """A `by *` total with no GROUP BY and no test of a one-row value, its own
    or a gate's."""
    tested = total.condition.concept_arguments if total.condition else []
    return (
        totals_by_all(total)
        and _aggregates_rows(total)
        and all(c.granularity != Granularity.SINGLE_ROW for c in tested)
    )


def _one_row_sides_last(cte: CTE) -> None:
    """A one-row side joined on nothing is beside every row, the padded one
    too, once it joins after the total that pads it: LEFT where it was, INNER
    to a total that has its row whatever it reads, or padding beside a total
    whose own join tests the WHERE."""
    if not _padding_sides(cte):
        return
    tested = tested_sources(cte, cte.joins, cte.condition)
    gated = any(
        isinstance(j, Join)
        and j.join_type == JoinType.RIGHT_OUTER
        and j.condition is not None
        and one_row_side(replace(j, condition=None)) is not None
        for j in cte.joins
    )
    kinds = OUTER_JOIN_TYPES if gated else (JoinType.LEFT_OUTER,)
    late = [
        j
        for j in cte.joins
        if isinstance(j, Join)
        and (side := one_row_side(j)) is not None
        and (
            j.join_type in kinds
            or (j.join_type == JoinType.INNER and _always_a_row(side))
        )
        and j.right.name not in tested
    ]
    cte.joins = [
        *(j for j in cte.joins if all(j is not x for x in late)),
        *(replace(j, join_type=JoinType.LEFT_OUTER) for j in late),
    ]


def _total_read(cte: CTE, address: str) -> CTE | None:
    """The CTE computing the total a column of `cte` is read off."""
    found: CTE | None = None
    reader = cte
    while True:
        sources = reader.source_map.get(address, [])
        parent = next((p for p in reader.parent_ctes if p.name in sources), None)
        if not isinstance(parent, CTE):
            return found
        reader = parent
        found = parent if totals_by_all(parent) else found


def _scalar_beside(cte: CTE, scalars: list[BuildConcept]) -> CTE | None:
    """The stored scalars' CTE `cte` joins or reads first, holding `scalars`."""
    reads = {c.address for c in scalars}
    return next(
        (
            p
            for p in cte.parent_ctes
            if isinstance(p, CTE)
            and scalar_side(Join(right=p, join_type=JoinType.INNER))
            and reads <= {c.address for c in p.output_columns}
        ),
        None,
    )


def _lift_total_gate(
    final: CTE, side: CTE, gate: list[BoolExpr]
) -> tuple[list[BoolExpr], list[Join]]:
    """A condition on a total keeps every row of the select or none, never the
    stored scalar's row `side` holds: it filters what the side's total reads,
    and joins the gate on the select's rows. Returns the conditions taken off
    `side`, and the joins of the totals the gate reads."""
    held = decompose_condition(side.condition) if side.condition is not None else []
    lifted: list[BoolExpr] = []
    joins: dict[str, Join] = {}
    for atom in [*held, *gate]:
        reads = [c for c in atom.row_arguments if c.grain.total]
        scalars = [c for c in atom.row_arguments if c not in reads]
        beside = _scalar_beside(side, scalars) if scalars else None
        if not _one_row(atom) or not reads or (scalars and beside is None):
            continue
        totals = [t for c in reads if (t := _total_read(side, c.address)) is not None]
        names = {t.name for t in totals}
        host = _gate_host(side, totals[0].name, set()) if len(names) == 1 else None
        if host is None or host is side or len(totals) != len(reads):
            continue
        parent = totals[0]
        if atom in held:
            lifted.append(atom)
        if beside is not None:
            _read_scalar(host, beside)
            _add_atoms(host, beside, [atom])
            for c in scalars:
                final.source_map[c.address] = [side.name]
            side.hidden_concepts -= {c.address for c in scalars}
        under = decompose_condition(host.condition) if host.condition else []
        if atom not in under:
            host.condition = combine_condition_atoms([*under, atom])
        for c in reads:
            host.source_map[c.address] = [parent.name]
            final.source_map[c.address] = [parent.name]
        joins[parent.name] = Join(right=parent, join_type=JoinType.LEFT_OUTER)
        final.parent_ctes = assume_unique(
            [*(p for p in final.parent_ctes if p is not parent), parent]
        )
    side.condition = combine_condition_atoms([a for a in held if a not in lifted])
    return lifted, list(joins.values())


def _gate_rows(final: CTE, gate: BoolExpr, authored: set[str]) -> None:
    """The rows join the stored scalar's one row on the condition that keeps
    all of them or none, and the totals join after: `A RIGHT JOIN s ON w
    INNER JOIN t`."""
    reads = {c.address for c in gate.concept_arguments}
    sides = [(j, s) for j in final.joins if (s := one_row_side(j)) is not None]
    host, side = next(
        ((j, s) for j, s in sides if reads <= {c.address for c in s.output_columns}),
        (None, None),
    )
    if not isinstance(host, Join) or side is None:
        raise ValueError(f"No one-row side of {final.name} holds {reads}")
    side.hidden_concepts = side.hidden_concepts - reads
    for address in reads:
        final.source_map[address] = [side.name]
    # a value only the gate reads was selected to reach here, never shown
    final.hidden_concepts = final.hidden_concepts | (reads - authored)
    singles = [j for j, _ in sides]
    own = decompose_condition(final.condition) if final.condition is not None else []
    lifted, gates = _lift_total_gate(final, side, own)
    condition = combine_condition_atoms([*own, gate, *lifted])
    final.condition = None
    final.joins = [
        *(j for j in final.joins if not any(j is s for s in singles)),
        *gates,
        replace(host, join_type=JoinType.RIGHT_OUTER, condition=condition),
        *(
            replace(s, join_type=JoinType.INNER)
            for s in singles
            if s is not host and isinstance(s, Join)
        ),
    ]


def _filter_by_scalar(total: CTE, side: CTE, atoms: list[BoolExpr]) -> None:
    """`atoms`, over `side`'s scalar and a total, filter what `total` reads."""
    for atom in atoms:
        reads = [c for c in atom.row_arguments if c.grain.total]
        parents = [_total_read(total, c.address) for c in reads]
        hosts = [
            _gate_host(total, p.name, set()) for p in parents if p is not None
        ] or [None]
        host = hosts[0]
        if host is None:
            continue
        if all(p is not side for p in host.parent_ctes):
            host.parent_ctes = assume_unique([*host.parent_ctes, side])
            host.joins = [*host.joins, Join(right=side, join_type=JoinType.INNER)]
        for c in atom.row_arguments:
            if c not in reads:
                host.source_map[c.address] = [side.name]
        held = decompose_condition(host.condition) if host.condition else []
        if atom not in held:
            host.condition = combine_condition_atoms([*held, atom])


def _compares_scalar(atom: BoolExpr, cte: CTE, side: CTE) -> bool:
    """`atom` compares a scalar `cte` reads off `side` with a total: no
    reader's filter of a body's column."""
    reads = atom.row_arguments
    scalars = [c for c in reads if side.name in cte.source_map.get(c.address, [])]
    totals = [c for c in reads if c.grain.total]
    return bool(scalars and totals) and all(
        c.derivation != Derivation.ROWSET and (c in scalars or c in totals)
        for c in reads
    )


def _total_gate(cte: CTE) -> tuple[Join, list[BoolExpr]] | None:
    """The join of a padded total, and the WHERE that decides which rows it
    joins, still on `cte` for one the render moves there."""
    for join in cte.joins:
        if not isinstance(join, Join) or not any(
            join.right is t for t in _padded_totals(cte)
        ):
            continue
        condition = join.condition or cte.condition
        if condition is not None:
            return join, decompose_condition(condition)
    return None


def _gate_on_scalar(cte: CTE) -> None:
    """A stored scalar compared with a total is read before the select's own
    total, and its row kept whatever the condition says: `A RIGHT JOIN s ON w
    INNER JOIN t`, t reading the rows w keeps."""
    if totals_by_all(cte) or (gate := _total_gate(cte)) is None:
        return
    host, atoms = gate
    for join in cte.joins:
        if not isinstance(join, Join) or join is host or not scalar_side(join):
            continue
        side = join.right
        if not isinstance(side, CTE):
            continue
        read = [a for a in atoms if _compares_scalar(a, cte, side)]
        if not read or not isinstance(host.right, CTE):
            continue
        _filter_by_scalar(host.right, side, read)
        filters = [] if host.condition or not cte.where_filters_total else atoms
        kept = [a for a in filters if a not in read]
        if host.condition is None:
            cte.condition = combine_condition_atoms(kept)
        cte.joins = [
            *(j for j in cte.joins if j is not host and j is not join),
            replace(
                join,
                join_type=JoinType.RIGHT_OUTER,
                condition=combine_condition_atoms([a for a in atoms if a not in kept]),
            ),
            replace(host, join_type=JoinType.INNER, condition=None),
        ]
        return


def _where_reads(statement: BuildSelectLineage) -> set[str]:
    where = statement.where_clause
    return {c.address for c in where.concept_arguments} if where is not None else set()


def _scalar_sources(side: CTE) -> list[CTE]:
    """`side` and the CTEs it only passes stored scalars on from, or combines
    them off."""
    sources = [side]
    for cte in sources:
        parents = [p for p in cte.parent_ctes if isinstance(p, CTE)]
        if all(scalar_side(Join(right=p, join_type=JoinType.INNER)) for p in parents):
            sources += [p for p in parents if all(p is not s for s in sources)]
    return sources


def _drops_with(cte: CTE, side: CTE) -> bool:
    """`cte` holds no row where `side` holds none: no outer join between them
    keeps a row beside it."""
    outer = (JoinType.FULL, JoinType.RIGHT_OUTER)
    if any(isinstance(j, Join) and j.join_type in outer for j in cte.joins):
        return False
    return any(
        p is side or (isinstance(p, CTE) and _drops_with(p, side))
        for p in cte.parent_ctes
    )


def _read_scalar(total: CTE, side: CTE) -> None:
    """`total` reads its rows beside the one row of `side`, or none."""
    if any(p is side for p in total.parent_ctes) or _drops_with(total, side):
        return
    total.parent_ctes = assume_unique([*total.parent_ctes, side])
    total.joins = [*total.joins, Join(right=side, join_type=JoinType.INNER)]


def _add_atoms(cte: CTE, side: CTE, atoms: list[BoolExpr]) -> None:
    """`atoms` over `side`'s scalar, tested by `cte`."""
    held = decompose_condition(cte.condition) if cte.condition is not None else []
    new = [a for a in atoms if a not in held]
    cte.condition = combine_condition_atoms([*held, *new])
    for c in (c for a in new for c in a.row_arguments):
        cte.source_map[c.address] = [side.name]


def _take_scalar_atoms(cte: CTE, side: CTE) -> list[BoolExpr]:
    """The conditions over `side`'s scalar alone that `cte` tests, taken off
    it."""
    held = decompose_condition(cte.condition) if cte.condition is not None else []
    taken = [
        a
        for a in held
        if a.row_arguments
        and all(
            cte.source_map.get(c.address) == [side.name]
            and c.derivation != Derivation.ROWSET
            for c in a.row_arguments
        )
    ]
    cte.condition = combine_condition_atoms([a for a in held if a not in taken])
    return taken


def _source_filters(side: CTE) -> list[BoolExpr]:
    return [
        a
        for c in _scalar_sources(side)
        if c.condition is not None
        for a in decompose_condition(c.condition)
    ]


def _takes_filter(reader: CTE, source: CTE) -> bool:
    """`source`'s filter reads the same on `reader`'s INNER join to it, or as
    the WHERE of a CTE reading nothing else."""
    joins = [j for j in reader.joins if isinstance(j, Join) and j.right is source]
    reads = {c.address for a in _source_filters(source) for c in a.row_arguments}
    return reads <= {c.address for c in source.output_columns} and (
        not reader.joins or [j.join_type for j in joins] == [JoinType.INNER]
    )


def _filter_read(reader: CTE, source: CTE, atoms: list[BoolExpr]) -> None:
    """`reader` tests `source`'s filter itself, and so does a total it shows."""
    for total in _padded_totals(reader):
        if all(p is not source for p in total.parent_ctes) and not _drops_with(
            total, source
        ):
            _read_scalar(total, source)
            _add_atoms(total, source, atoms)
    if not reader.joins:
        _add_atoms(reader, source, atoms)
        return
    reader.joins = [
        (
            replace(j, condition=combine_condition_atoms([*_join_atoms(j), *atoms]))
            if isinstance(j, Join) and j.right is source
            else j
        )
        for j in reader.joins
    ]
    for c in (c for a in atoms for c in a.row_arguments):
        reader.source_map[c.address] = [source.name]


def _join_atoms(join: Join) -> list[BoolExpr]:
    return decompose_condition(join.condition) if join.condition is not None else []


def _lists_columns(expr: object) -> bool:
    """`expr` tests membership in a list naming columns (`g in (f, 9)`), which
    its arguments leave out: it cannot be moved to another CTE."""
    if isinstance(expr, BuildParenthetical):
        return _lists_columns(expr.content)
    if isinstance(expr, BuildConditional):
        return _lists_columns(expr.left) or _lists_columns(expr.right)
    return (
        isinstance(expr, BuildComparison)
        and isinstance(expr.right, (ListWrapper, TupleWrapper))
        and any(isinstance(i, (BuildConcept, BuildConceptArgs)) for i in expr.right)
    )


def _source_atoms(side: CTE, cte: CTE, ctes: list[CTE | UnionCTE]) -> list[BoolExpr]:
    """The filter of the scalar's sources, moved to every other CTE reading
    one: the scalar's own row outlives it. Nothing, where one cannot take it."""
    sources = _scalar_sources(side)
    atoms = _source_filters(side)
    if any(_lists_columns(a) for a in atoms):
        return []
    readers = [
        (c, p)
        for c in ctes
        if c is not cte and all(c is not s for s in sources)
        for p in c.parent_ctes
        if any(p is s for s in sources)
    ]
    moved: list[tuple[CTE, CTE, list[BoolExpr]]] = []
    for reader, source in readers:
        if (
            not isinstance(reader, CTE)
            or not isinstance(source, CTE)
            or not _takes_filter(reader, source)
        ):
            return []
        moved.append((reader, source, _source_filters(source)))
    read = {c.address for a in atoms for c in a.row_arguments}
    for c in sources:
        c.condition = None
        c.hidden_concepts = c.hidden_concepts - read
    for reader, source, held in moved:
        source.hidden_concepts = source.hidden_concepts - {
            c.address for a in held for c in a.row_arguments
        }
        _filter_read(reader, source, held)
    return atoms


def _shows(cte: CTE, side: CTE | UnionCTE) -> bool:
    """A visible column of `cte` is computed from one of `side`'s."""
    held = {c.address for c in side.output_columns}
    seen: set[str] = set()
    stack = list(_visible(cte))
    while stack:
        concept = stack.pop()
        if concept.address in held:
            return True
        if concept.address not in seen and concept.lineage is not None:
            seen.add(concept.address)
            stack += concept.lineage.concept_arguments
    return False


def _take_body_atoms(
    cte: CTE, havings: list[_BodyHaving], select: bool
) -> list[BoolExpr]:
    """The body's conditions `cte` still tests, taken off it; a filter of the
    completed rows, its HAVING or a reader's, stays."""
    if cte.condition is None or cte.where_filters_total:
        return []
    held = decompose_condition(cte.condition)
    taken = [
        a
        for a in held
        if not _all_having(a, havings)
        and (select or all(c.derivation != Derivation.ROWSET for c in a.row_arguments))
    ]
    cte.condition = combine_condition_atoms([a for a in held if a not in taken])
    return taken


def _reads_total(select: SelectLineage | MultiSelectLineage) -> bool:
    where = select.where_clause
    return where is not None and any(
        c.address == ALL_ROWS_ADDRESS for c in where.concept_arguments
    )


def _own_body_gate(cte: CTE, ctes: list[CTE | UnionCTE], final_gated: bool) -> bool:
    """A total `cte`'s rows are gated on is its one body's: no reader's WHERE
    reads one."""
    selects = {
        c.lineage.rowset.name: c.lineage.rowset.select
        for held in ctes
        for c in held.output_columns
        if isinstance(c.lineage, BuildRowsetItem)
    }
    gated = {name for name, select in selects.items() if _reads_total(select)}
    names = {
        c.lineage.rowset.name
        for c in _visible(cte)
        if isinstance(c.lineage, BuildRowsetItem)
    }
    return not final_gated and len(names) == 1 and gated == names


def _lower_body_gate(
    cte: CTE, ctes: list[CTE | UnionCTE], statement: BuildSelectLineage
) -> None:
    """A body's gate joined above the CTE holding its padded total drops that
    total's row: it joins the body's rows, and what the total reads, there."""
    if len(cte.joins) != 1 or not isinstance(join := cte.joins[0], Join):
        return
    gate = join.right
    bases = [p for p in cte.parent_ctes if p is not gate]
    if (
        join.join_type != JoinType.INNER
        or not _on_nothing(join)
        or not isinstance(gate, CTE)
        or gate.condition is None
        or not totals_by_all(gate)
        or len(bases) != 1
        or not isinstance(body := bases[0], CTE)
        or sum(body in c.parent_ctes for c in ctes) != 1
        or any(gate.name in cte.source_map.get(c.address, []) for c in _visible(cte))
    ):
        return
    totals = _padded_totals(body)
    where = statement.where_clause
    final_gated = where is not None and any(
        c.grain.total for c in where.conditional.row_arguments
    )
    if (
        not totals
        or not all(_computes_total(t) for t in totals)
        or not _own_body_gate(cte, ctes, final_gated)
    ):
        return
    for total in totals:
        _read_scalar(total, gate)
    body.joins = [join, *body.joins]
    body.parent_ctes = assume_unique([*body.parent_ctes, gate])
    cte.joins = []
    cte.parent_ctes = assume_unique([body])


def _gate_body(
    cte: CTE,
    own: set[str],
    ctes: list[CTE | UnionCTE],
    havings: list[_BodyHaving],
    select: bool = False,
) -> None:
    """A body's condition on a stored scalar drops the body's rows, never its
    total's: the scalar joins before the total, which reads the rows it keeps.
    One the body shows keeps its row too: `A RIGHT JOIN s ON w INNER JOIN t`.
    `own` is what the reader's WHERE reads. A `select` beside its own total
    does as a body, and every condition of its WHERE is its own."""
    if _computes_total(cte):
        return
    totals = [
        j
        for j in cte.joins
        if isinstance(j, Join)
        and isinstance(j.right, CTE)
        and _on_nothing(j)
        and totals_by_all(j.right)
        and not j.right.grain.components
        and _shows(cte, j.right)
    ]
    for join in list(cte.joins):
        side = one_row_side(join)
        if side is None or not isinstance(join, Join) or not scalar_side(join):
            continue
        if not totals or own & {c.address for c in side.output_columns}:
            continue
        rest = [j for j in cte.joins if j is not join]
        atoms = [*_take_scalar_atoms(cte, side), *_join_atoms(join)]
        filtered = bool(_source_filters(side))
        tested = [c for c in (cte.condition, *(t.condition for t in totals)) if c]
        compared = [
            a
            for c in tested
            for a in decompose_condition(c)
            if _compares_scalar(a, cte, side)
        ]
        if not atoms and not filtered and not compared:
            continue
        for total in totals:
            assert isinstance(total.right, CTE)
            _filter_by_scalar(total.right, side, compared)
            _read_scalar(total.right, side)
            _add_atoms(total.right, side, atoms)
        if not atoms and not compared and not _shows(cte, side):
            cte.joins = [replace(join, join_type=JoinType.INNER), *rest]
            continue
        atoms = atoms + _source_atoms(side, cte, ctes)
        gated = {c.address for a in atoms for c in a.row_arguments}
        side.hidden_concepts = side.hidden_concepts - gated
        for address in gated:
            cte.source_map[address] = [side.name]
        moved = _take_body_atoms(cte, havings, select) + [
            a for t in totals if t.condition for a in decompose_condition(t.condition)
        ]
        cte.joins = [
            *(j for j in rest if all(j is not t for t in totals)),
            replace(
                join,
                join_type=JoinType.RIGHT_OUTER,
                condition=combine_condition_atoms([*atoms, *moved]),
            ),
            *(replace(t, join_type=JoinType.INNER, condition=None) for t in totals),
        ]
        return
    _scalars_last(cte)


def _same_rows(a: CTE, b: CTE) -> bool:
    """Two totals of one input: a scan each could share."""
    return (
        all(
            _aggregates_rows(c)
            and not c.joins
            and not c.grain.components
            and not c.semi_join_filters
            and not c.hidden_concepts
            and c.limit is None
            for c in (a, b)
        )
        and {d.identifier for d in a.source.datasources}
        == {d.identifier for d in b.source.datasources}
        and a.base_name == b.base_name
        and a.condition == b.condition
        and a.condition_placement.having == b.condition_placement.having
        and {p.name for p in a.parent_ctes} == {p.name for p in b.parent_ctes}
    )


def _merge_sibling_totals(final: CTE, ctes: list[CTE | UnionCTE]) -> None:
    """`sum(x)` and `sum(x) by *` in a keyless select are one CTE's."""
    base = next((p for p in final.parent_ctes if p.name == final.base_name), None)
    for total in _padded_totals(final):
        if (
            not isinstance(base, CTE)
            or total is base
            or not _same_rows(base, total)
            or any(total in c.parent_ctes for c in ctes if c is not final)
        ):
            continue
        for column in total.output_columns:
            append_new(base.output_columns, column)
        base.source_map = {**total.source_map, **base.source_map}
        final.source_map = {
            address: list(
                dict.fromkeys(base.name if n == total.name else n for n in names)
            )
            for address, names in final.source_map.items()
        }
        final.joins = [
            j for j in final.joins if not (isinstance(j, Join) and j.right is total)
        ]
        final.parent_ctes = assume_unique(
            [p for p in final.parent_ctes if p is not total]
        )
        ctes[:] = [c for c in ctes if c is not total]


def _pad_onto_kept_row(cte: CTE) -> None:
    """The rows join onto the row the WHERE kept (`kept_rows`), ahead of the
    one-row values beside them, which that row carries too."""
    held = next(
        (
            j
            for j in cte.joins
            if isinstance(j, Join)
            and j.join_type == JoinType.INNER
            and _on_nothing(j)
            and isinstance(j.right, CTE)
            and any(is_kept_row(c.address) for c in _visible(j.right))
        ),
        None,
    )
    if held is None:
        return
    assert isinstance(held.right, CTE)
    rest = [j for j in cte.joins if j is not held]
    beside = [j for j in rest if one_row_side(j) is not None]
    cte.joins = [
        *(j for j in rest if j not in beside),
        replace(held, join_type=JoinType.RIGHT_OUTER),
        *beside,
    ]
    _values_beside_total(cte, [held.right])


def _joins_right(reader: CTE | UnionCTE, side: CTE) -> bool:
    return isinstance(reader, CTE) and any(
        isinstance(j, Join) and j.right is side for j in reader.joins
    )


def _gated_total(cte: CTE) -> bool:
    """A total its WHERE's one-row test keeps or empties."""
    return totals_by_all(cte) and (
        _grouped_by_gate(cte) or (cte.condition is not None and _one_row(cte.condition))
    )


def _foldable(cte: CTE, total: CTE, ctes: list[CTE | UnionCTE]) -> bool:
    """`cte` only computes over `total`, and whatever else reads `total` joins
    both on nothing."""
    readers = [c for c in ctes if cte in c.parent_ctes]
    others = [c for c in ctes if total in c.parent_ctes and c is not cte]
    return (
        not (cte.joins or cte.group_to_grain or cte.condition or cte.limit)
        and totals_by_all(cte)
        and totals_by_all(total)
        and all(_joins_right(c, cte) for c in readers)
        and all(any(c is r for r in readers) for c in others)
        and all(_joins_right(c, total) for c in others)
        and (
            _gated_total(total)
            or any(
                isinstance(c, CTE) and c.condition is not None and _one_row(c.condition)
                for c in readers
            )
        )
    )


def _fold_values_over_totals(ctes: list[CTE | UnionCTE]) -> None:
    """A CTE that only computes a value over a gated total (`(count(x) by *) +
    1`) is that total's: the total computes it, and pads as any other does."""
    for cte in ctes[:-1]:
        total = cte.parent_ctes[0] if len(cte.parent_ctes) == 1 else None
        if (
            not isinstance(cte, CTE)
            or not isinstance(total, CTE)
            or not _foldable(cte, total, ctes)
        ):
            continue
        over = [c for c in cte.output_columns if not cte.source_map.get(c.address)]
        read = {c.address for c in _visible(cte)}
        for reader in ctes:
            if isinstance(reader, CTE) and cte in reader.parent_ctes:
                read |= {a for a, n in reader.source_map.items() if total.name in n}
                # one join to the total, the one that pads
                reader.joins = [
                    j
                    for j in reader.joins
                    if not (isinstance(j, Join) and j.right is total)
                ]
                reader.parent_ctes = assume_unique(
                    [p for p in reader.parent_ctes if p is not total]
                )
                _read_from(reader, cte, total)
        total.output_columns = assume_unique([*total.output_columns, *over])
        total.hidden_concepts = {c.address for c in total.output_columns} - read
        for concept in over:
            total.source_map[concept.address] = []
        ctes[:] = [c for c in ctes if c is not cte]


def _constant_side(cte: CTE | UnionCTE) -> bool:
    return (
        isinstance(cte, CTE)
        and not cte.parent_ctes
        and not cte.joins
        and not cte.render_from_clause
        and bool(cte.output_columns)
        and all(computed_constant(c) for c in cte.output_columns)
    )


def _drop_constant_side(cte: CTE, side: CTE) -> bool:
    """`cte` computes `side`'s constants itself, reading from its rows."""
    joins = [j for j in cte.joins if isinstance(j, Join)]
    others = [j for j in joins if j.right is not side]
    reads_side = cte.base_name == side.name
    if len(joins) != len(cte.joins) or (reads_side and not others):
        return False
    if any(
        not _on_nothing(j)
        and (j.right is side or j.left is side)
        or any(p.node is side for p in j.pairs)
        for j in joins
    ):
        return False
    if reads_side:
        base = next(
            (j for j in others if _on_nothing(j) and j.right.grain.components),
            others[0],
        )
        if not _on_nothing(base):
            return False
        others.remove(base)
        cte.base_name_override = cte.base_alias_override = base.right.name
    cte.joins = [replace(j, left=None) if j.left is side else j for j in others]
    cte.parent_ctes = assume_unique([p for p in cte.parent_ctes if p is not side])
    for column in side.output_columns:
        cte.source_map[column.address] = []
    return True


def _inline_constant_sides(ctes: list[CTE | UnionCTE]) -> None:
    """A constant planned as a row of its own is the same beside every row, the
    padded one included: its reader computes it. A side holding a WHERE may be
    no row, so it stays unless a total pads the rows it is beside."""
    dropped = False
    for cte in ctes:
        if not isinstance(cte, CTE):
            continue
        for side in list(cte.parent_ctes):
            if (
                isinstance(side, CTE)
                and _constant_side(side)
                and (
                    side.condition is None or any(c.grain.total for c in _visible(cte))
                )
            ):
                dropped = _drop_constant_side(cte, side) or dropped
    if dropped:
        read = {p.name for c in ctes for p in c.parent_ctes} | {ctes[-1].name}
        ctes[:] = [c for c in ctes if c.name in read]


def _one_row_tests(cte: CTE) -> list[BoolExpr]:
    tests = [cte.condition, *(j.condition for j in cte.joins if isinstance(j, Join))]
    return [
        a
        for where in tests
        if where is not None
        for a in decompose_condition(where)
        if _one_row(a)
    ]


def _gate_joined_totals(cte: CTE, ctes: list[CTE | UnionCTE]) -> None:
    """`A FULL JOIN t WHERE w` or `A RIGHT JOIN t on w`, w of a gate t does not
    read: t's rows are those w keeps too, so t is over none where w fails. A
    HAVING of a total shown drops the row, whatever t is."""
    shown = {
        c.address
        for c in _visible(cte)
        if c.grain.total or isinstance(c.lineage, BuildAggregateWrapper)
    }
    atoms = [
        a
        for a in _one_row_tests(cte)
        if not any(c.address in shown for c in a.row_arguments)
    ]
    for total in _padded_totals(cte) if atoms else []:
        names = {
            n
            for a in atoms
            for c in a.row_arguments
            for n in cte.source_map.get(c.address, [])
        }
        gates = [p for p in cte.parent_ctes if p.name in names and isinstance(p, CTE)]
        if (
            len(gates) != 1
            or len(names) != 1
            or gates[0] is total
            or gates[0].grain.components
            or _reads_cte(total, gates[0].name, set())
            or _reads_cte(gates[0], total.name, set())
        ):
            continue
        if any(total in c.parent_ctes for c in ctes if c is not cte):
            total = _own_copy(total, [cte])
            ctes.insert(ctes.index(cte), total)
        _read_scalar(total, gates[0])
        _add_atoms(total, gates[0], atoms)


def _gate_atoms(cte: CTE, seen: set[str]) -> list[BoolExpr]:
    """The one-row tests `cte`, or a CTE its rows come from, makes; not one it
    only looks a value up in (`exists`)."""
    seen.add(cte.name)
    below = [p for p in _joined_parents(cte) if p.name not in seen]
    return _one_row_tests(cte) + [a for p in below for a in _gate_atoms(p, seen)]


def _total_ungated(side: CTE, gates: set[str], tested: set[str]) -> bool:
    """`side` shows a total over rows a gate in `gates` rejects: the gate is
    its own CTE, or no CTE the total is computed in makes its test, of the
    values `tested`."""
    if side.name in gates:
        return True
    if _aggregates_rows(side) and any(
        c.address in tested for a in _one_row_tests(side) for c in a.row_arguments
    ):
        return False
    below = [
        p
        for p in side.parent_ctes
        if isinstance(p, CTE)
        and p.name not in gates
        and not p.grain.components
        and any(map(_shows_total, _visible(p)))
    ]
    if below:
        return any(_total_ungated(p, gates, tested) for p in below)
    return not any(
        c.address in tested for a in _gate_atoms(side, set()) for c in a.row_arguments
    )


def _test(cte: CTE, atoms: list[BoolExpr], gate: CTE) -> None:
    """`cte` makes the tests `atoms`, of values it reads off `gate`."""
    where = decompose_condition(cte.condition) if cte.condition else []
    cte.condition = combine_condition_atoms([*where, *atoms])
    read = {c.address for atom in atoms for c in atom.row_arguments}
    cte.source_map |= {address: [gate.name] for address in read}
    gate.hidden_concepts = gate.hidden_concepts - read


def _test_beside_total(end: CTE) -> None:
    """A gate the rows of `end` were tested by below it is tested in `end`
    too, where a total joined there holds the gate's value."""
    for total in _padded_totals(end):
        held = {c.address for c in _visible(total)}
        for side in _row_sources(end):
            if side is total:
                continue
            for atom in _gate_atoms(side, {total.name}):
                read = {c.address for c in atom.row_arguments}
                if read <= held:
                    _test(end, [atom], total)


def _totals_within(concept: BuildConcept) -> list[BuildConcept]:
    """The totals `concept` is computed from, at any depth."""
    arguments = concept.lineage.concept_arguments if concept.lineage else []
    totals = [
        a
        for a in arguments
        if a.grain.total and a.granularity == Granularity.SINGLE_ROW
    ]
    return totals + [t for a in arguments for t in _totals_within(a)]


def _where_drops_total(final: CTE, shown: list[BuildConcept]) -> None:
    """A total `final` shows is not over the rows its one-row gates keep, so
    where they fail its whole row is the padded one: the WHERE is set to drop
    the total's own, and the padded row is written out. A gate's value outside
    `shown` is carried for the gate alone."""
    tests = _one_row_tests(final)
    tested = {c.address for a in tests for c in a.row_arguments}
    gates = {n for a in tested for n in final.source_map.get(a, [])}
    joined = [
        (gate, own)
        for gate in _gates(final)
        if (own := _one_row_tests(gate))
        and {c.address for a in own for c in a.row_arguments}
        <= {c.address for c in gate.output_columns}
    ]
    tested |= {c.address for _, own in joined for a in own for c in a.row_arguments}
    if not tested:
        return
    carried = tested - {c.address for c in shown}
    read = {
        n
        for c in _visible(final)
        if _shows_total(c) and c.address not in carried
        for t in [c, *_totals_within(c)]
        for n in final.source_map.get(t.address, [])
    }
    if not any(
        p.name in read and isinstance(p, CTE) and _total_ungated(p, gates, tested)
        for p in final.parent_ctes
    ):
        return
    for gate, own in joined:
        _test(final, own, gate)
    held = [j.condition for j in final.joins if isinstance(j, Join) and j.condition]
    final.joins = [
        (
            replace(j, join_type=JoinType.FULL, condition=None)
            if isinstance(j, Join) and j.condition
            else j
        )
        for j in final.joins
    ]
    final.condition = combine_condition_atoms(
        [a for w in [final.condition, *held] if w for a in decompose_condition(w)]
    )
    final.where_filters_total = True


def _reads_only(side: CTE, reader: CTE, ctes: list[CTE | UnionCTE]) -> bool:
    """`reader` alone reads `side`, and keeps no row the gates of `side` drop."""
    tested = _one_row_tests(reader)
    gates = _gates(reader)
    gated = all(a in tested for a in _one_row_tests(side)) and all(
        any(g is r for r in gates) for g in _gates(side)
    )
    return gated and not any(
        p is side for c in ctes if c is not reader for p in c.parent_ctes
    )


def _pad_value_sides(ctes: list[CTE | UnionCTE]) -> None:
    """Values over totals, gated in their CTE by one-row values, are over
    no rows where the gate fails, not gone: the CTE keeps its row, where its
    reader is gated itself."""
    for reader in list(ctes):
        for side in _padding_sides(reader) if isinstance(reader, CTE) else []:
            if (
                isinstance(reader, CTE)
                and not side.pad_total
                and not side.completed_atoms
                and (
                    _one_row(side.condition)
                    or (side.condition is None and _gates(side))
                )
                and _reads_only(side, reader, ctes)
                and any(c.grain.total for c in _visible(side))
                and not _aggregates_rows(side)
            ):
                values = {c.address: c for c in _visible(side)}
                side.pad_total = _write_padded_row(side, values, ctes)


def _body_values(cte: CTE, name: str) -> dict[str, BuildConcept] | None:
    """What each column of `cte` is in the rowset `name`'s body, or None if one
    is not the body's own."""
    values = {}
    for c in _visible(cte):
        lineage = c.lineage
        if isinstance(lineage, BuildRowsetItem):
            if lineage.rowset.name != name:
                return None
            values[c.address] = lineage.content
        else:
            values[c.address] = c
    return values


def _drops_rows(select: SelectLineage | MultiSelectLineage) -> bool:
    return (
        _filtered(select)
        or not isinstance(select, SelectLineage)
        or (select.limit is not None or select.grouping is not None)
    )


def _padded_body(ctes: list[CTE | UnionCTE]) -> tuple[str, dict[str, BuildConcept]]:
    """The keyed rowset body that is one row at least, showing a total under a
    WHERE, and its columns the plan reads. None (no name) where another rowset drops
    rows too, which the CTE the body ends in may do for it."""
    items = [
        c.lineage
        for cte in ctes
        for c in cte.output_columns
        if isinstance(c.lineage, BuildRowsetItem)
    ]
    dropping = {
        i.rowset.name: i.rowset.select for i in items if _drops_rows(i.rowset.select)
    }
    if len(dropping) != 1:
        return "", {}
    ((name, select),) = dropping.items()
    columns = {i.content.address: i.content for i in items if i.rowset.name == name}
    if (
        not isinstance(select, SelectLineage)
        or select.having_clause is not None
        or select.limit is not None
        or select.grouping is not None
        or not any(map(_shows_total, columns.values()))
        or not _keyed(list(columns.values()))
    ):
        return "", {}
    return name, columns


def _pad_body_end(
    ctes: list[CTE | UnionCTE], final: CTE, statement: BuildSelectLineage
) -> None:
    """A rowset body's padded row, written out where the body ends, as a
    select's is (`_may_lose_total`)."""
    name, columns = _padded_body(ctes)
    end = _body_end(ctes, name, set(columns)) if name else None
    # a reader's filter folded into the body's end drops the row too
    if end is None or end.pad_total or (end is final and _filtered(statement)):
        return
    values = _body_values(end, name)
    if values is not None:
        end.pad_total = _write_padded_row(end, values, ctes)
        if end.pad_total:
            _test_beside_total(end)
            _where_drops_total(end, list(values.values()))


def _body_end(ctes: list[CTE | UnionCTE], name: str, columns: set[str]) -> CTE | None:
    """The first CTE holding every column the plan reads of a body."""
    for cte in ctes:
        values = _body_values(cte, name) if isinstance(cte, CTE) else None
        if (
            isinstance(cte, CTE)
            and values is not None
            and columns <= {c.address for c in values.values()}
        ):
            return cte
    return None


def mark_padding(
    ctes: list[CTE | UnionCTE],
    statement: BuildSelectLineage | BuildMultiSelectLineage,
    environment: Environment,
    authored: set[str],
) -> None:
    final = ctes[-1]
    if not isinstance(final, CTE) or not isinstance(statement, BuildSelectLineage):
        return
    _inline_constant_sides(ctes)
    _drop_scalar_literals(ctes)
    _fold_values_over_totals(ctes)
    shown = {c.address for c in statement.output_components}
    # a WHERE the final holds is the statement's, not a body's folded into it
    own_where = statement.where_clause is not None or final.condition is None
    final.pad_rows = pads_constants(final, statement)
    final.pad_total = pads_total(statement)
    pads = statement_pads(statement)
    bodied = any(
        isinstance(c.lineage, RowsetItem) for c in environment.concepts.values()
    )
    if bodied:
        _split_shared_totals(ctes, _body_columns(statement))
    havings = _body_havings(environment) if bodied else []
    if pads:
        _gate_beside_rows(final, ctes, havings)
    for cte in list(ctes):
        if isinstance(cte, CTE) and _joins_own_gate(cte, final, statement):
            _gate_beside_rows(cte, ctes, havings)
    for cte in list(ctes):
        if isinstance(cte, CTE) and not cte.semi_join_filters:
            _gate_totals(cte, ctes)
    if statement.where_clause is not None:
        where = {c.address for c in statement.where_clause.concept_arguments}
        gate_keyless(final, ctes, shown, where)
    if bodied:
        _gate_bodies(ctes, final, statement, pads, havings)
        if not pads:
            _pad_bodies(ctes, final, _filtered(statement))
    if pads and statement.row_gate is None and _loses_total(final, statement):
        _pad_over_total(ctes, final, statement, _values_over_total(statement), shown)
    elif pads:
        _mark_pushed_having(ctes, final, statement)
        _hold_having(final, statement)
        if statement.row_gate is not None:
            _gate_rows(final, statement.row_gate.conditional, authored)
        else:
            _ungroup_total(final, ctes, shown)
            _lift_totals(ctes, final)
            gate_beside_total(final, ctes, shown)
            _scalars_last(final)
        _restore_having(final)
        _retest_having(final, statement)
    else:
        _pad_over_total(ctes, final, statement, _values_over_total(statement), shown)
        final.where_filters_total = statement.where_clause is not None
    for cte in ctes:
        if isinstance(cte, CTE):
            _lower_body_gate(cte, ctes, statement)
            if cte is not final:
                _gate_body(cte, set(), ctes, havings)
            elif not pads:
                _gate_body(cte, _where_reads(statement), ctes, havings)
            elif statement.row_gate is None:
                _gate_body(cte, set(), ctes, havings, select=True)
            _gate_on_scalar(cte)
    for cte in list(ctes):
        if isinstance(cte, CTE):
            _gate_joined_totals(cte, ctes)
    _pad_value_sides(ctes)
    _in_dependency_order(ctes)
    _merge_sibling_totals(final, ctes)
    if havings:
        _complete_bodies(ctes, havings)
    _join_totals_once(ctes)
    for cte in ctes:
        if isinstance(cte, CTE):
            _keep_padded_base(cte)
    if final.pad_rows:
        _null_ranks_off_base(final)
    bodies: dict[str, tuple[bool, bool]] | None = None
    if final.joins:
        bodies = _keyed_bodies(environment)
        _zero_fill_beside_total(final, bodies)
        if not final.grain.components:
            _null_filtered_bodies(final)
    for cte in ctes:
        if isinstance(cte, CTE) and cte.joins and cte.grain.components:
            _one_row_sides_last(cte)
            _values_beside_total(
                cte, _padding_sides(cte) + _gating_scalars(cte) + _padded_base(cte)
            )
            _pad_onto_kept_row(cte)
    for cte in ctes:
        if not isinstance(cte, CTE) or cte.grain.components or not _visible(cte):
            continue
        bodies = _keyed_bodies(environment) if bodies is None else bodies
        keyless, cte.total_of_constants = _totals_over_kept(cte, statement, bodies)
        cte.keeps_empty_total = keyless or totals_by_all(cte)
        cte.total_over_kept = keyless and _aggregates_one_row(
            cte, shown if cte is final and own_where else None
        )
    if pads and not final.pad_total and _may_lose_total(statement):
        final.pad_total = _padded_row(final, statement, ctes)
        if final.pad_total:
            _where_drops_total(final, statement.output_components)
    if bodied:
        _pad_body_end(ctes, final, statement)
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
