"""A row a WHERE keeps may hold none of the select's keys: `where pop > 15
select tree, 1` keeps a city with no trees. With no key kept at all, that row
still carries the select's scalars, beside NULL keys
(`formal/Trilogy/Population.lean`, `padded`).

The plan's joins drop such a row, so `kept_row` asks for one apart: a scalar
subquery over the WHERE, a row only where it kept one. The select holds it,
hidden, and its rows join onto it (`padding._pad_onto_kept_row`).
"""

from collections.abc import Callable
from dataclasses import replace
from typing import Any

from trilogy.core.constants import KEPT_ROW_PREFIX, rowset_alias_prefix
from trilogy.core.construction.concepts import arbitrary_to_concept
from trilogy.core.enums import (
    BooleanOperator,
    ConceptSource,
    Derivation,
    Granularity,
    Modifier,
    Purpose,
)
from trilogy.core.models.author.concept import Concept, Grain, Metadata
from trilogy.core.models.author.conditions import (
    Conditional,
    Parenthetical,
    WhereClause,
)
from trilogy.core.models.author.lineage import (
    RowsetItem,
    RowsetLineage,
    SelectLineage,
)
from trilogy.core.models.environment.environment import Environment
from trilogy.utility import string_to_hash

Lookup = Callable[[str], Concept | None]


class _NotARow(Exception):
    """A value that reads more than the stored columns of its own row."""


def _stored_keys(concept: Concept | None, lookup: Lookup) -> set[str]:
    """The keys of the stored columns a value reads; none for a scalar."""
    if concept is None:
        raise _NotARow()
    if concept.derivation == Derivation.CONSTANT:
        return set()
    if concept.derivation == Derivation.ROOT:
        if concept.granularity == Granularity.SINGLE_ROW:
            return set()
        return set(concept.keys or ()) or {concept.address}
    if concept.derivation != Derivation.BASIC or concept.lineage is None:
        raise _NotARow()
    return _keys_read(concept.lineage.concept_arguments, lookup)


def _keys_read(arguments: Any, lookup: Lookup) -> set[str]:
    keys: set[str] = set()
    for argument in arguments:
        keys |= _stored_keys(lookup(argument.address), lookup)
    return keys


def _parents(key: str, environment: Environment) -> dict[str, bool]:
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
                concept = environment.concepts.get(column.concept.address)
                if concept is None or concept.purpose != Purpose.KEY:
                    continue
                may_lack = childless or Modifier.PARTIAL in column.modifiers
                if concept.address in (key, current) or (
                    concept.address in found and found[concept.address] >= may_lack
                ):
                    continue
                found[concept.address] = may_lack
                pending.append((concept.address, may_lack))
    return found


def _listed(key: str, environment: Environment) -> bool:
    """A source holds every value of `key`, those with no child row too."""
    return any(
        source.grain.components == {key}
        and any(c.concept.address == key and c.is_complete for c in source.columns)
        for source in environment.datasources.values()
    )


def _without_keys(condition: Any, keys: set[str], lookup: Lookup) -> Any | None:
    """What decides `condition` on a row holding none of `keys`: a part that
    reads one is unknown there. None where nothing does."""
    if isinstance(condition, Parenthetical):
        inner = _without_keys(condition.content, keys, lookup)
        return None if inner is None else Parenthetical(content=inner)
    if isinstance(condition, Conditional):
        left = _without_keys(condition.left, keys, lookup)
        right = _without_keys(condition.right, keys, lookup)
        if left is not None and right is not None:
            return replace(condition, left=left, right=right)
        if condition.operator == BooleanOperator.AND:
            return None
        return left if left is not None else right
    if any(condition.existence_arguments):
        raise _NotARow()
    return None if _keys_read(condition.row_arguments, lookup) & keys else condition


def _select_keys(statement: SelectLineage, lookup: Lookup) -> set[str]:
    """The stored keys of the select's row columns, its aggregates aside."""
    keys: set[str] = set()
    for ref in statement.selection:
        concept = lookup(ref.address)
        if concept is not None and concept.derivation == Derivation.ROOT:
            keys |= _stored_keys(concept, lookup)
    return keys


def kept_row(
    statement: SelectLineage, condition: Any, environment: Environment, lookup: Lookup
) -> Concept | None:
    """A value that is one row where `condition` keeps a row, for a select
    whose keys that row may lack."""
    keys = _select_keys(statement, lookup)
    if not keys or statement.scoped_joins or statement.grouping is not None:
        return None
    try:
        reduced = _without_keys(condition, keys, lookup)
        read = _keys_read(reduced.row_arguments, lookup) if reduced else set()
    except _NotARow:
        return None
    parents = [_parents(key, environment) for key in keys]
    if (
        not read
        or not all(read <= p.keys() for p in parents)
        or not any(all(p[k] for p in parents) and _listed(k, environment) for k in read)
    ):
        return None
    return _row_where(reduced, environment)


def _row_where(condition: Any, environment: Environment) -> Concept:
    name = f"{KEPT_ROW_PREFIX}{string_to_hash(str(condition))}"
    known = environment.concepts.get(f"{name}.one")
    if isinstance(known, Concept):
        return known
    one = arbitrary_to_concept(1, environment, name=f"{rowset_alias_prefix(name)}one")
    where = WhereClause(conditional=condition)
    select = SelectLineage(
        selection=[one.reference],
        hidden_components=set(),
        local_concepts={one.address: one},
        where_clauses=[where],
    )
    row = Concept(
        name="one",
        namespace=name,
        datatype=one.datatype,
        purpose=one.purpose,
        derivation=Derivation.ROWSET,
        granularity=Granularity.SINGLE_ROW,
        grain=Grain(),
        keys=set(),
        metadata=Metadata(concept_source=ConceptSource.CTE),
    )
    row.lineage = RowsetItem(
        content=one.reference,
        rowset=RowsetLineage(
            name=name, derived_concepts=[row.reference], select=select, scalar=True
        ),
    )
    for concept in (one, row):
        # a plan's own, so a frozen environment holds it too
        environment.concepts[concept.address] = concept
        environment.concepts.hidden.add(concept.address)
    return row
