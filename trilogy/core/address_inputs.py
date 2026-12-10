"""Bind an address's column inputs from the condition of the CTE that reads it.

``address fn(latitude, longitude)`` and ``file `x.py`(latitude)`` declare that
each read of the datasource is one call, and that ``latitude`` and
``longitude`` are inputs rather than outputs: the query must pin each with
``= <literal>`` or ``= <constant>`` (a constant or parameter). That value fills
the argument and is projected back as the column, so the planner's own WHERE
(which is kept) holds trivially and the concept stays joinable.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence
from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.enums import BooleanOperator, ComparisonOperator
from trilogy.core.exceptions import MissingSourceArgumentException
from trilogy.core.models.build import (
    BuildComparison,
    BuildConcept,
    BuildConditional,
    BuildDatasource,
    BuildParamaterizedConceptReference,
    BuildParenthetical,
)
from trilogy.core.models.datasource import Address, AddressArgument
from trilogy.core.models.execute import (
    CTE,
    DatasourceCTE,
    QueryDatasource,
    UnionCTE,
    _datasource_column_for_concept,
)

_VALUE_TYPES = (str, int, float, bool, Decimal, date, datetime)


def cte_datasource(cte: CTE) -> BuildDatasource | None:
    """The one raw datasource a CTE reads, if it reads exactly one."""
    if isinstance(cte, DatasourceCTE):
        return cte.datasource
    base = cte.source.base_datasource
    return base if isinstance(base, BuildDatasource) else None


def _and_atoms(condition: Any) -> list[Any]:
    if isinstance(condition, BuildParenthetical):
        return _and_atoms(condition.content)
    if (
        isinstance(condition, BuildConditional)
        and condition.operator == BooleanOperator.AND
    ):
        return _and_atoms(condition.left) + _and_atoms(condition.right)
    return [condition]


def _value(value: Any) -> Any:
    """A literal, or a constant or parameter's value; None for anything else."""
    if isinstance(value, BuildParamaterizedConceptReference):
        value = value.value
    return value if isinstance(value, _VALUE_TYPES) else None


def _column_for(datasource: BuildDatasource, concept: BuildConcept) -> str | None:
    alias = _datasource_column_for_concept(datasource, concept)
    return alias if isinstance(alias, str) else None


def pinned_values(condition: Any, datasource: BuildDatasource) -> dict[str, list[Any]]:
    """Datasource column -> the values ``column = literal`` (or constant)
    atoms pin it to."""
    pinned: dict[str, list[Any]] = defaultdict(list)
    if condition is None:
        return pinned
    for atom in _and_atoms(condition):
        if not isinstance(atom, BuildComparison) or atom.operator != (
            ComparisonOperator.EQ
        ):
            continue
        for side, other in ((atom.left, atom.right), (atom.right, atom.left)):
            value = _value(other)
            if not isinstance(side, BuildConcept) or value is None:
                continue
            column = _column_for(datasource, side)
            if column is not None and value not in pinned[column]:
                pinned[column].append(value)
    return pinned


def bound_values(
    address: Address, condition: Any, datasource: BuildDatasource | None
) -> dict[str, Any]:
    """Each input column's single pinned value; raise naming the first that
    has none (or more than one)."""
    pinned = pinned_values(condition, datasource) if datasource else {}
    bound: dict[str, Any] = {}
    for column in address.bound_columns:
        values = pinned.get(column, [])
        if len(values) != 1:
            raise MissingSourceArgumentException(
                _message(address, column, values, datasource)
            )
        bound[column] = values[0]
    return bound


def bind_address(address: Address, cte: CTE | None) -> Address:
    """``address`` as ``cte`` reads it: each input filled with its pinned
    value, and recorded in ``inputs`` to be projected back as its column."""
    if not address.bound_columns:
        return address
    datasource = cte_datasource(cte) if cte is not None else None
    values = bound_values(
        address, cte.condition if cte is not None else None, datasource
    )
    arguments = [
        (
            AddressArgument(
                value=values[str(a.value)], name=a.name, reference=str(a.value)
            )
            if a.bound
            else a
        )
        for a in address.arguments or []
    ]
    return replace(address, arguments=arguments, inputs=values)


def _collect(
    source: QueryDatasource, seen: set[int], found: dict[tuple, Address]
) -> None:
    if id(source) in seen:
        return
    seen.add(id(source))
    for datasource in source.datasources:
        if isinstance(datasource, QueryDatasource):
            _collect(datasource, seen, found)
        elif isinstance(datasource.address, Address):
            address = datasource.address
            # One with inputs is read as the CTE rendering it binds it.
            if not address.bound_columns:
                found.setdefault(_key(address), address)


def _key(address: Address) -> tuple:
    return (address.location, address.type.value, address.source_args)


def collect_source_addresses(ctes: Sequence[CTE | UnionCTE]) -> list[Address]:
    """Every distinct leaf datasource address a set of CTEs reads, inputs
    bound, as the CTEs will render them.

    Used to give the dialect a chance to materialize sources the generated SQL
    can only reference by name (see ``BaseDialect.prepare_sources``).
    """
    found: dict[tuple, Address] = {}
    seen: set[int] = set()
    for cte in ctes:
        _collect(cte.source, seen, found)
        if not isinstance(cte, CTE):
            continue
        for inlined in cte.inlined_parents:
            _collect(inlined.source, seen, found)
        address = cte.source_address
        if isinstance(address, Address) and address.bound_columns:
            bound = bind_address(address, cte)
            found.setdefault(_key(bound), bound)
    return list(found.values())


def _spelling(concept: BuildConcept) -> str:
    """The concept as a query would write it."""
    if concept.namespace == DEFAULT_NAMESPACE:
        return concept.name
    return concept.address


def _message(
    address: Address,
    column: str,
    values: list[Any],
    datasource: BuildDatasource | None,
) -> str:
    concept = column
    name = "a datasource"
    if datasource is not None:
        name = f"Datasource '{datasource.name}'"
        concept = next(
            (_spelling(c.concept) for c in datasource.columns if c.alias == column),
            column,
        )
    if values:
        return (
            f"{name} calls {address.location} once per read, but the query pins"
            f" `{concept}` to {len(values)} values"
            f" ({', '.join(str(v) for v in values)}). Filter it to one."
        )
    return (
        f"{name} calls {address.location}, which needs `{concept}` as an"
        f" argument. Add a `where {concept} = <value>` filter to the query."
    )
