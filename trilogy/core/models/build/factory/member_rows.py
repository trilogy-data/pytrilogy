"""An aggregate of a value a nullable key fixes reads the rows naming a member
of that key: over lines of which some name no supplier, `sum(coalesce(weight,
1))` is `sum(coalesce(weight, 1) ? supplier_id is not null)`. The aggregate is
built as that filter, so the planner's filter path decides the rows."""

from dataclasses import replace

from trilogy.constants import MagicConstants
from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    Derivation,
    Modifier,
    Purpose,
)
from trilogy.core.models.author.concept import ConceptRef
from trilogy.core.models.author.conditions import (
    Comparison,
    Conditional,
    WhereClause,
)
from trilogy.core.models.author.functions import AggregateWrapper, FilterItem
from trilogy.core.models.build.concept import BuildConcept, get_concept_arguments
from trilogy.core.models.build.functions import BuildFilterItem, BuildFunction
from trilogy.core.models.environment.environment import Environment

_ROW_DERIVATIONS = (Derivation.BASIC, Derivation.CONSTANT)


def unnamed_keys(environment: Environment) -> frozenset[str]:
    """The keys some source binds `?`: a row of it may name no member."""
    found: set[str] = set()
    for datasource in environment.datasources.values():
        for column in datasource.columns:
            concept = environment.concepts.get(column.concept.address)
            if (
                Modifier.NULLABLE in column.modifiers
                and concept is not None
                and concept.purpose == Purpose.KEY
                and Modifier.NULLABLE not in concept.modifiers
            ):
                found.add(concept.address)
    return frozenset(found)


def _unfiltered(value: object) -> object:
    lineage = value.lineage if isinstance(value, BuildConcept) else value
    return lineage.content if isinstance(lineage, BuildFilterItem) else value


def _roots(value: object) -> list[BuildConcept] | None:
    """The stored columns a row value reads, or None past a row-shape change."""
    roots: list[BuildConcept] = []
    seen: set[str] = set()
    stack = get_concept_arguments(value)
    while stack:
        concept = stack.pop()
        if concept.address in seen:
            continue
        seen.add(concept.address)
        if concept.derivation == Derivation.ROOT:
            roots.append(concept)
        elif concept.derivation in _ROW_DERIVATIONS:
            stack.extend(get_concept_arguments(concept.lineage))
        else:
            return None
    return roots


def _property_of(concept: BuildConcept, key: str) -> bool:
    return concept.derivation == Derivation.ROOT and set(concept.keys or ()) == {key}


def _fixed_by(value: object, unnamed: frozenset[str]) -> str | None:
    """The nullable key whose member alone fixes `value`."""
    roots = _roots(value)
    if not roots:
        return None
    keys = {k for root in roots for k in root.keys or ()}
    if len(keys) != 1 or not keys <= unnamed:
        return None
    (key,) = keys
    return key if all(_property_of(root, key) for root in roots) else None


def shows_value_of(address: str, key: str, environment: Environment) -> bool:
    """`address` is a row value computed from `key`'s properties alone."""
    concept = environment.concepts.get(address)
    if concept is None or concept.derivation != Derivation.BASIC:
        return False
    seen: set[str] = set()
    stack = [concept]
    found = False
    while stack:
        current = stack.pop()
        if current.address in seen:
            continue
        seen.add(current.address)
        if current.derivation == Derivation.ROOT:
            if set(current.keys or ()) != {key}:
                return False
            found = True
        elif current.derivation in _ROW_DERIVATIONS:
            stack.extend(
                c
                for ref in current.concept_arguments
                if (c := environment.concepts.get(ref.address)) is not None
            )
        else:
            return False
    return found


def _takes_a_default(value: object) -> bool:
    from trilogy.core.processing.v4_helper.network_nulls import takes_a_default

    return takes_a_default(value)


def member_key(
    function: BuildFunction, by: list[BuildConcept], unnamed: frozenset[str]
) -> str | None:
    """The key whose members alone the aggregate reads: in total, or grouped
    by that key. A group of another key reads the default on its own rows, and
    one that shows the value reads what is shown."""
    if not unnamed:
        return None
    for argument in function.arguments:
        value = _unfiltered(argument)
        key = _fixed_by(value, unnamed)
        if key is None or not _takes_a_default(value):
            continue
        grain = {c.address: c for c in by}
        if not grain or (
            key in grain
            and all(a == key or _property_of(c, key) for a, c in grain.items())
        ):
            return key
    return None


def members_only(base: AggregateWrapper, key: str) -> AggregateWrapper:
    named = Comparison(
        left=ConceptRef(address=key),
        right=MagicConstants.NULL,
        operator=ComparisonOperator.IS_NOT,
    )
    arguments = []
    for argument in base.function.arguments:
        if isinstance(argument, FilterItem):
            where = Conditional(
                left=argument.where.conditional,
                right=named,
                operator=BooleanOperator.AND,
            )
            arguments.append(
                FilterItem(
                    content=argument.content, where=WhereClause(conditional=where)
                )
            )
        else:
            arguments.append(
                FilterItem(content=argument, where=WhereClause(conditional=named))
            )
    return replace(base, function=replace(base.function, arguments=arguments))
