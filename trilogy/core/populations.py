"""A keyless select's totals read the WHERE's population
(`formal/Trilogy/Population.lean`).

A select with no keys and a total is one row whatever its WHERE keeps: its
scalars are filled in, and each total reads the rows the WHERE kept at its
argument's grain. Two of those populations have no rows the plan can host the
WHERE on:

- a condition over scalars alone (`where fun > 50`) holds of every row or of
  none, so it empties every total's population, never the select's row;
- a scalar argument (`sum(1)`, `count(fun)`) has one record, present when the
  WHERE kept any row.

A WHERE conjunct true with every column unknown is true of every row
(`independent_truth_suffices`), so it is dropped: `where true or x > 100`
keeps the select's row over no records.

The two scalar populations become a CASE around the total, `CASE WHEN <scalar conditions> AND
<population exists> THEN agg ELSE <agg over nothing> END`, the population's
existence a `by *` count of the rest of the WHERE's rows, which the plan does
read under the WHERE.
"""

from collections.abc import Callable
from dataclasses import replace
from functools import partial, reduce
from typing import Any

from trilogy.constants import MagicConstants
from trilogy.core.assertions import map_expression, walk_expression
from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.construction.concepts import arbitrary_to_concept
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    Derivation,
    FunctionType,
    Granularity,
)
from trilogy.core.functions.factory import FunctionFactory
from trilogy.core.kept_rows import Lookup, kept_row
from trilogy.core.models.author.concept import Concept, ConceptArgs, ConceptRef
from trilogy.core.models.author.conditions import (
    Comparison,
    Conditional,
    Parenthetical,
    SubselectComparison,
    WhereClause,
)
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    CaseElse,
    CaseWhen,
    FilterItem,
    Function,
    WindowItem,
)
from trilogy.core.models.author.lineage import (
    MultiSelectLineage,
    RowsetItem,
    SelectLineage,
    SubselectItem,
)
from trilogy.core.models.author.select_grain import reads_bare_aggregate
from trilogy.core.models.environment.environment import Environment

ZERO_ON_EMPTY = (FunctionType.COUNT, FunctionType.COUNT_DISTINCT)


def _lookup(statement: SelectLineage, environment: Environment) -> Lookup:
    def find(address: str) -> Concept | None:
        return statement.local_concepts.get(address) or environment.concepts.get(
            address
        )

    return find


def _is_scalar(concept: Concept | None, lookup: Lookup) -> bool:
    """A value of the `<*>` grain that reads no population: a constant, a
    stored `<*>` root, or an expression over them."""
    if concept is None or concept.granularity != Granularity.SINGLE_ROW:
        return False
    if concept.derivation in (Derivation.CONSTANT, Derivation.ROOT):
        return True
    if concept.derivation != Derivation.BASIC or concept.lineage is None:
        return False
    return _reads_scalars(concept.lineage, lookup)


def _reads_scalars(expr: Any, lookup: Lookup) -> bool:
    return all(_is_scalar(lookup(a.address), lookup) for a in expr.concept_arguments)


def _conjuncts(condition: Any) -> list[Any]:
    if isinstance(condition, Conditional) and condition.operator == BooleanOperator.AND:
        return _conjuncts(condition.left) + _conjuncts(condition.right)
    if isinstance(condition, Parenthetical):
        inner = _conjuncts(condition.content)
        if len(inner) > 1:
            return inner
    return [condition]


def _and(parts: list[Any]) -> Any:
    return reduce(
        lambda left, right: Conditional(
            left=left, right=right, operator=BooleanOperator.AND
        ),
        parts,
    )


_UNKNOWN = object()

_COMPARE: dict[str, Callable[[Any, Any], bool]] = {
    ComparisonOperator.EQ.value: lambda a, b: a == b,
    ComparisonOperator.NE.value: lambda a, b: a != b,
    ComparisonOperator.LT.value: lambda a, b: a < b,
    ComparisonOperator.GT.value: lambda a, b: a > b,
    ComparisonOperator.LTE.value: lambda a, b: a <= b,
    ComparisonOperator.GTE.value: lambda a, b: a >= b,
}


def _literal(expr: Any) -> Any:
    """A literal expression's value (None for NULL), or `_UNKNOWN` for one
    that reads a column or is not folded here."""
    if isinstance(expr, (bool, int, float, str)):
        return expr
    if expr is MagicConstants.NULL:
        return None
    if isinstance(expr, Parenthetical):
        return _literal(expr.content)
    if isinstance(expr, Conditional):
        return _truth(expr)
    if isinstance(expr, Comparison):
        compare = _COMPARE.get(expr.operator.value)
        left, right = _literal(expr.left), _literal(expr.right)
        if compare is None or _UNKNOWN in (left, right):
            return _UNKNOWN
        if left is None or right is None:
            return None
        return compare(left, right)
    if isinstance(expr, Function) and expr.operator == FunctionType.COALESCE:
        for argument in expr.arguments:
            value = _literal(argument)
            if value is not None:
                return value
        return None
    return _UNKNOWN


def _truth(condition: Any) -> bool | None:
    """Kleene truth with every column unknown."""
    if isinstance(condition, Conditional):
        left, right = _truth(condition.left), _truth(condition.right)
        if condition.operator == BooleanOperator.AND:
            if False in (left, right):
                return False
            return True if left and right else None
        if True in (left, right):
            return True
        return False if left is False and right is False else None
    value = _literal(condition)
    return value if isinstance(value, bool) else None


def _scalar_condition(condition: Any, lookup: Lookup) -> bool:
    return not isinstance(condition, SubselectComparison) and _reads_scalars(
        condition, lookup
    )


def _one_row(expr: Any, lookup: Lookup) -> bool:
    """A scalar, a `by *` total, or an expression over them: as a condition it
    keeps every row or none."""
    if isinstance(expr, ConceptRef):
        concept = lookup(expr.address)
        return _is_scalar(concept, lookup) or (
            concept is not None
            and concept.derivation in (Derivation.AGGREGATE, Derivation.BASIC)
            and _one_row(concept.lineage, lookup)
        )
    if isinstance(expr, AggregateWrapper):
        return bool(expr.by) and _global(expr)
    if isinstance(expr, Function):
        return all(_one_row(a, lookup) for a in expr.arguments)
    if isinstance(expr, SubselectComparison):
        return False
    if isinstance(expr, (Comparison, Conditional)):
        return _one_row(expr.left, lookup) and _one_row(expr.right, lookup)
    if isinstance(expr, Parenthetical):
        return _one_row(expr.content, lookup)
    return not isinstance(expr, ConceptArgs)


def _global(aggregate: AggregateWrapper) -> bool:
    return all(b.address == ALL_ROWS_ADDRESS for b in aggregate.by)


class _Gate:
    def __init__(
        self,
        environment: Environment,
        lookup: Lookup,
        scalar: list[Any],
        rest: list[Any],
        keyed: bool = False,
        row: Concept | None = None,
        body: bool = False,
        kept: Concept | None = None,
    ):
        self.keyed = keyed
        self.body = body
        self.environment = environment
        self.factory = FunctionFactory(environment)
        self.lookup = lookup
        self.scalar = scalar
        self.all_rows = environment.concepts[ALL_ROWS_ADDRESS].reference
        self.exists = (
            Comparison(
                left=AggregateWrapper(
                    function=self.factory.create_function(
                        [
                            (
                                # the rows the WHERE keeps, a NULL value's too
                                Parenthetical(
                                    content=Comparison(
                                        left=row.reference,
                                        right=MagicConstants.NULL,
                                        operator=ComparisonOperator.IS,
                                    )
                                )
                                if row is not None
                                else FilterItem(
                                    content=1, where=WhereClause(conditional=_and(rest))
                                )
                            )
                        ],
                        FunctionType.COUNT,
                    ),
                    by=[self.all_rows],
                ),
                right=0,
                operator=ComparisonOperator.GT,
            )
            if rest
            else None
        )
        if kept is not None:
            self.exists = Comparison(
                left=kept.reference,
                right=MagicConstants.NULL,
                operator=ComparisonOperator.IS_NOT,
            )

    def total(self, aggregate: AggregateWrapper) -> Any:
        # beside keys a bare aggregate groups by them, and a total of rows
        # reads the kept ones under the WHERE
        scalar = _reads_scalars(aggregate.function, self.lookup)
        if not _global(aggregate) or (self.keyed and not aggregate.by):
            return aggregate
        conditions = list(self.scalar)
        if self.exists is not None and scalar:
            conditions.append(self.exists)
        if not conditions:
            return aggregate
        if self.body:
            # its reader's plan cannot tell the body has no keys
            aggregate = replace(aggregate, by=aggregate.by or [self.all_rows])
        empty = (
            0 if aggregate.function.operator in ZERO_ON_EMPTY else MagicConstants.NULL
        )
        return self.factory.create_function(
            [
                CaseWhen(comparison=_and(conditions), expr=aggregate),
                CaseElse(expr=empty),
            ],
            FunctionType.CASE,
        )

    def expr(self, expr: Any) -> Any:
        """The expression with each outermost total gated, a named one inline."""
        return map_expression(expr, self._gated)

    def _gated(self, node: Any) -> Any:
        if isinstance(node, AggregateWrapper):
            return self.total(node)
        if isinstance(node, (WindowItem, RowsetItem, SubselectItem)):
            return node
        if not isinstance(node, ConceptRef):
            return None
        concept = self.lookup(node.address)
        if concept is None or not _over_total(concept, self.environment, self.keyed):
            return node
        gated = self.expr(concept.lineage)
        if gated is concept.lineage:
            return node
        return gated if isinstance(gated, Function) else Parenthetical(content=gated)


def _over_total(concept: Concept, environment: Environment, keyed: bool) -> bool:
    """A total, or a value over one: in a select with no keys, a bare
    aggregate is one too."""
    return concept.grain.total or (
        not keyed and reads_bare_aggregate(concept.reference, environment)
    )


def _keyless_with_totals(
    statement: SelectLineage, environment: Environment, lookup: Lookup
) -> bool:
    outputs = [lookup(ref.address) for ref in statement.selection]
    return all(
        c is not None
        and c.granularity == Granularity.SINGLE_ROW
        and c.derivation != Derivation.ROWSET
        for c in outputs
    ) and any(
        c is not None and _over_total(c, environment, keyed=False) for c in outputs
    )


def _reads_stored(parts: list[Any], lookup: Lookup) -> bool:
    concepts = [lookup(a.address) for p in parts for a in p.concept_arguments]
    return any(c is not None and c.derivation == Derivation.ROOT for c in concepts)


def _row_output(statement: SelectLineage, lookup: Lookup) -> Concept | None:
    """A selected column of the select's rows."""
    outputs = (lookup(ref.address) for ref in statement.selection)
    return next(
        (
            c
            for c in outputs
            if c is not None
            and c.granularity != Granularity.SINGLE_ROW
            and c.derivation == Derivation.ROOT
        ),
        None,
    )


def _inline_tested_totals(statement: SelectLineage, lookup: Lookup) -> SelectLineage:
    """A total the select shows and the WHERE tests by one name: the WHERE
    reads the rows before it and the select those after, so the WHERE's is
    written out, and gating the name leaves it."""
    shown = {ref.address: lookup(ref.address) for ref in statement.selection}
    totals = {
        address: Parenthetical(content=c.lineage)
        for address, c in shown.items()
        if c is not None
        and isinstance(c.lineage, AggregateWrapper)
        and c.grain.total
        and c.lineage.function.concept_arguments
    }
    if not any(
        a.address in totals
        for w in statement.where_clauses
        for a in w.conditional.concept_arguments
    ):
        return statement
    return replace(
        statement,
        where_clauses=[
            WhereClause(
                conditional=map_expression(
                    w.conditional,
                    lambda n: (
                        totals.get(n.address) if isinstance(n, ConceptRef) else None
                    ),
                )
            )
            for w in statement.where_clauses
        ],
    )


def _gated_locals(
    statement: SelectLineage, environment: Environment, gate: _Gate
) -> dict[str, Concept] | None:
    """The select's concepts with each total gated, one it names from the
    environment included, or None if none changed."""
    local = dict(statement.local_concepts)
    changed = False
    named = {ref.address: gate.lookup(ref.address) for ref in statement.selection}
    # only a total over a literal is still tested by name
    tested = {
        a.address
        for w in statement.where_clauses
        for a in w.conditional.concept_arguments
    }
    for address, concept in {**named, **statement.local_concepts}.items():
        if (
            concept is None
            or concept.lineage is None
            or isinstance(concept.lineage, RowsetItem)
            or not _over_total(concept, environment, gate.keyed)
            or address in tested
        ):
            continue
        lineage = gate.expr(concept.lineage)
        if lineage is concept.lineage:
            continue
        changed = True
        local[address] = arbitrary_to_concept(
            lineage,
            environment,
            namespace=concept.namespace,
            name=concept.name,
            metadata=concept.metadata,
        )
    return local if changed else None


def _reads(
    concept: Concept | None,
    lookup: Lookup,
    test: Callable[[Concept], bool],
    seen: set[str],
) -> bool:
    if concept is None or concept.address in seen:
        return False
    seen.add(concept.address)
    if test(concept):
        return True
    return (
        concept.derivation != Derivation.ROWSET
        and concept.lineage is not None
        and any(
            _reads(lookup(a.address), lookup, test, seen)
            for a in concept.lineage.concept_arguments
        )
    )


def _stored_scalar(concept: Concept) -> bool:
    return (
        concept.derivation == Derivation.ROOT
        and concept.granularity == Granularity.SINGLE_ROW
    )


def _literal_total(concept: Concept) -> bool:
    return concept.grain.total and any(
        isinstance(n, AggregateWrapper) and not n.function.concept_arguments
        for n in walk_expression(concept.lineage)
    )


def _scalar_total(concept: Concept, lookup: Lookup) -> bool:
    return concept.grain.total and any(
        isinstance(n, AggregateWrapper) and _reads_scalars(n.function, lookup)
        for n in walk_expression(concept.lineage)
    )


def _shown(statement: SelectLineage, lookup: Lookup) -> list[Concept]:
    found = [
        lookup(ref.address)
        for ref in statement.selection
        if ref.address not in statement.hidden_components
    ]
    return [c for c in found if c is not None]


def _shows_total(statement: SelectLineage, lookup: Lookup) -> bool:
    return any(c.grain.total for c in _shown(statement, lookup))


def _pads_kept_row(statement: SelectLineage, lookup: Lookup) -> bool:
    """The select shows a value that a kept row with none of its keys has: a
    scalar, or a total over one."""
    over_scalars = partial(_scalar_total, lookup=lookup)
    return any(
        _is_scalar(c, lookup) or _reads(c, lookup, over_scalars, set())
        for c in _shown(statement, lookup)
    )


def _hold(statement: SelectLineage, kept: Concept) -> SelectLineage:
    return replace(
        statement,
        selection=[*statement.selection, kept.reference],
        hidden_components=statement.hidden_components | {kept.address},
        local_concepts={**statement.local_concepts, kept.address: kept},
    )


def _row_gated(
    statement: SelectLineage,
    environment: Environment,
    lookup: Lookup,
    scalar: list[Any],
    rest: list[Any],
) -> SelectLineage | None:
    """A keyed select showing a stored scalar beside a total, or a total over a
    literal, under a condition on stored scalars: the condition keeps every row
    or none, so it gates the totals and the rows' join
    (`SelectLineage.row_gate`), and the scalar, whatever it holds, is still
    shown."""
    # a literal condition gates as one on the scalar does
    held = [p for p in scalar if not p.concept_arguments or _reads_stored([p], lookup)]
    outputs = [lookup(ref.address) for ref in statement.selection]
    if (
        not held
        or statement.grouping is not None
        or all(c is None or c.granularity == Granularity.SINGLE_ROW for c in outputs)
        or not any(c and c.grain.total for c in outputs)
        or not any(
            _reads(c, lookup, _stored_scalar, set())
            or (
                _reads_stored(held, lookup) and _reads(c, lookup, _literal_total, set())
            )
            for c in outputs
        )
    ):
        return None
    kept = [p for p in scalar if p not in held] + rest
    if all(_one_row(p, lookup) for p in kept):
        # with no condition on the rows, a total in the WHERE reads what a
        # selected one does
        held, kept = held + kept, []
    row = _row_output(statement, lookup)
    keyless = kept_row(statement, _and(kept), environment, lookup) if kept else None
    gate = _Gate(environment, lookup, held, kept, True, row, kept=keyless)
    shown = {ref.address for ref in statement.selection}
    hidden = {a.address: a for p in held for a in p.concept_arguments}
    added = [ref for address, ref in hidden.items() if address not in shown]
    return replace(
        statement,
        selection=[*statement.selection, *added],
        local_concepts=_gated_locals(statement, environment, gate)
        or statement.local_concepts,
        where_clauses=[WhereClause(conditional=_and(kept))] if kept else [],
        row_gate=WhereClause(conditional=_and(held)),
    )


def _tests_outputs(statement: SelectLineage) -> bool:
    """A HAVING (if any) of selected values alone, which gating carries to it;
    a total written in it is not gated."""
    if statement.having_clause is None:
        return True
    shown = {ref.address for ref in statement.selection}
    return all(
        a.address in shown
        for a in statement.having_clause.conditional.concept_arguments
    )


def scope_totals(
    statement: SelectLineage, environment: Environment, body: bool = False
) -> SelectLineage:
    """The select with its independently true conjuncts dropped and, keyless,
    its scalar conditions and scalar-argument totals rewritten to read the
    WHERE's population."""
    if len(statement.where_clauses) != 1:
        return statement
    lookup = _lookup(statement, environment)
    statement = _inline_tested_totals(statement, lookup)
    parts = [
        p
        for p in _conjuncts(statement.where_clauses[0].conditional)
        if _truth(p) is not True
    ]
    if not parts:
        return replace(statement, where_clauses=[])
    scalar = [p for p in parts if _scalar_condition(p, lookup)]
    rest = [p for p in parts if not _scalar_condition(p, lookup)]
    if not _keyless_with_totals(statement, environment, lookup):
        gated = (
            _row_gated(statement, environment, lookup, scalar, rest)
            if not body
            else None
        )
        if gated is not None:
            return gated
        row = _row_output(statement, lookup)
        kept = (
            kept_row(statement, _and(parts), environment, lookup)
            if _pads_kept_row(statement, lookup)
            else None
        )
        keyed = (
            _gated_locals(
                statement,
                environment,
                # a WHERE of scalars alone holds whatever rows there are
                _Gate(
                    environment,
                    lookup,
                    [],
                    parts,
                    True,
                    row if rest else None,
                    kept=kept,
                ),
            )
            if row is not None
            and (rest or not _reads_stored(parts, lookup))
            and statement.grouping is None
            else None
        )
        if (
            kept is not None
            and statement.having_clause is None
            and not _shows_total(statement, lookup)
        ):
            statement = _hold(statement, kept)
        if keyed is None and len(parts) == len(
            _conjuncts(statement.where_clauses[0].conditional)
        ):
            return statement
        return replace(
            statement,
            local_concepts=keyed or statement.local_concepts,
            where_clauses=[WhereClause(conditional=_and(parts))],
        )
    # a total in the WHERE reads the rows before it, one selected those after:
    # with nothing else in the WHERE the two are one
    if rest and all(_one_row(p, lookup) for p in rest):
        scalar, rest = parts, []
    local = _gated_locals(
        statement, environment, _Gate(environment, lookup, scalar, rest, body=body)
    )
    if not _tests_outputs(statement) or statement.grouping is not None:
        return replace(statement, where_clauses=[WhereClause(conditional=_and(parts))])
    if local is None and not scalar:
        return replace(statement, where_clauses=[WhereClause(conditional=_and(parts))])
    return replace(
        statement,
        local_concepts=local or statement.local_concepts,
        where_clauses=[WhereClause(conditional=_and(rest))] if rest else [],
    )


def scope_body(select: SelectLineage, environment: Environment) -> SelectLineage:
    """`scope_totals` for a rowset body, with no `row_gate`: only the
    statement's final applies one."""
    return scope_totals(select, environment, body=True)


def gated_body_columns(
    select: SelectLineage | MultiSelectLineage, environment: Environment
) -> dict[str, Concept]:
    """A rowset body's columns as `scope_totals` rewrites them, for a reader
    that computes one from its lineage."""
    if not isinstance(select, SelectLineage) or not select.where_clauses:
        return {}
    scoped = scope_body(select, environment).local_concepts
    return {a: c for a, c in scoped.items() if c is not select.local_concepts.get(a)}
