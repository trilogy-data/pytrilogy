"""What a select's WHERE says before it is planned.

A total the select shows and the WHERE tests by one name is two totals: the
WHERE's reads the rows before it.

How a select's totals, scalars and rows then stand beside each other is
`trilogy.core.processing.spine`.
"""

from collections.abc import Callable
from dataclasses import replace

from trilogy.core.assertions import map_expression
from trilogy.core.models.author.concept import Concept, ConceptRef
from trilogy.core.models.author.conditions import (
    Parenthetical,
    WhereClause,
)
from trilogy.core.models.author.functions import AggregateWrapper
from trilogy.core.models.author.lineage import SelectLineage
from trilogy.core.models.environment.environment import Environment

Lookup = Callable[[str], Concept | None]


def _lookup(statement: SelectLineage, environment: Environment) -> Lookup:
    def find(address: str) -> Concept | None:
        return statement.local_concepts.get(address) or environment.concepts.get(
            address
        )

    return find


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


def settle_where(statement: SelectLineage, environment: Environment) -> SelectLineage:
    """The select with the totals its WHERE tests written out."""
    if len(statement.where_clauses) != 1:
        return statement
    return _inline_tested_totals(statement, _lookup(statement, environment))
