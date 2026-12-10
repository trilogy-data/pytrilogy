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
    BoolExpr,
    BuildBetween,
    BuildComparison,
    BuildConcept,
    BuildConditional,
    BuildDatasource,
    BuildGrain,
    BuildParamaterizedConceptReference,
    BuildParenthetical,
)
from trilogy.core.models.datasource import Address, AddressArgument
from trilogy.core.models.execute import (
    CTE,
    DatasourceCTE,
    InputProvider,
    Join,
    QueryDatasource,
    UnionCTE,
    _datasource_column_for_concept,
)
from trilogy.utility import UniqueList, unique

_BOOL_EXPRS = (BuildComparison, BuildConditional, BuildParenthetical, BuildBetween)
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
    return _pins(address, condition, datasource, frozenset())


def _pins(
    address: Address,
    condition: Any,
    datasource: BuildDatasource | None,
    provided: frozenset[str],
) -> dict[str, Any]:
    pinned = pinned_values(condition, datasource) if datasource else {}
    bound: dict[str, Any] = {}
    for column in address.bound_columns:
        values = pinned.get(column, [])
        if len(values) == 1:
            bound[column] = values[0]
        elif column not in provided or values:
            raise MissingSourceArgumentException(
                _message(address, column, values, datasource)
            )
    return bound


def bind_values(address: Address, values: dict[str, Any]) -> Address:
    """``address`` with each input in ``values`` filled, and recorded in
    ``inputs`` to be projected back as its column."""
    if not values:
        return address
    arguments = [
        (
            AddressArgument(
                value=values[str(a.value)], name=a.name, reference=str(a.value)
            )
            if a.bound and str(a.value) in values
            else a
        )
        for a in address.arguments or []
    ]
    return replace(address, arguments=arguments, inputs={**address.inputs, **values})


def bind_address(address: Address, cte: CTE | None) -> Address:
    """``address`` as ``cte`` reads it: each input filled with its pinned
    value. An input a joined source supplies (``cte.input_provider``) stays
    unbound, for the caller to fill per value."""
    if not address.bound_columns:
        return address
    datasource = cte_datasource(cte) if cte is not None else None
    provider = cte.input_provider if cte is not None else None
    provided = frozenset(c for c, _ in provider.columns) if provider else frozenset()
    pins = _pins(address, cte.condition if cte else None, datasource, provided)
    return bind_values(address, pins)


def attach_input_providers(ctes: Sequence[CTE | UnionCTE]) -> None:
    """Record on each CTE reading a source with unpinned inputs the source
    joined to it on exactly those inputs, which supplies their values: the
    source is then called once per distinct value it holds."""
    for cte in ctes:
        if not isinstance(cte, CTE) or not isinstance(cte.source_address, Address):
            continue
        datasource = cte_datasource(cte)
        if datasource is None or not cte.source_address.bound_columns:
            continue
        pinned = pinned_values(cte.condition, datasource)
        unpinned = [c for c in cte.source_address.bound_columns if c not in pinned]
        if unpinned:
            cte.input_provider = _find_provider(cte, datasource, unpinned, ctes)


def _find_provider(
    cte: CTE,
    datasource: BuildDatasource,
    unpinned: list[str],
    ctes: Sequence[CTE | UnionCTE],
) -> InputProvider | None:
    concept_of = {
        c.alias: c.concept.address for c in datasource.columns if c.alias in unpinned
    }
    needed = {address: column for column, address in concept_of.items()}
    for parent in ctes:
        if not isinstance(parent, CTE):
            continue
        for join in parent.joins:
            if not isinstance(join, Join):
                continue
            found = _provided(join, cte.name, needed)
            if found is None:
                continue
            node, columns = found
            source = cte_datasource(node) if isinstance(node, CTE) else None
            if source is None or (
                isinstance(source.address, Address) and source.address.bound_columns
            ):
                continue
            assert isinstance(node, CTE)
            return InputProvider(
                datasource=source,
                columns=tuple(columns.items()),
                condition=_condition_on([node.condition, parent.condition], source),
            )
    return None


def _provided(
    join: Join, name: str, needed: dict[str, str]
) -> tuple[Any, dict[str, BuildConcept]] | None:
    """The one node ``join`` pairs with CTE ``name`` on every needed input,
    and the concept it supplies each input column with."""
    columns: dict[str, BuildConcept] = {}
    node: Any = None
    for pair in join.pairs:
        if pair.node.name == name:
            mine, theirs, other = pair.left, pair.right, join.right
        elif join.right.name == name:
            mine, theirs, other = pair.right, pair.left, pair.node
        else:
            continue
        column = needed.get(mine.address)
        if column is None:
            continue
        if node is not None and node.name != other.name:
            return None
        node = other
        columns[column] = theirs
    if node is None or set(columns) != set(needed.values()):
        return None
    return node, columns


def _condition_on(
    conditions: list[Any], datasource: BuildDatasource
) -> BoolExpr | None:
    """The conjuncts of ``conditions`` (the provider's own, and the joining
    CTE's) that read only ``datasource``'s columns: a value they reject joins
    no row the query keeps, so needs no call."""
    held = {c.address for c in datasource.concepts}
    kept: list[BoolExpr] = [
        atom
        for condition in conditions
        if condition is not None
        for atom in _and_atoms(condition)
        if isinstance(atom, _BOOL_EXPRS)
        and all(c.address in held for c in atom.concept_arguments)
    ]
    if not kept:
        return None
    out = kept[0]
    for atom in kept[1:]:
        out = BuildConditional(left=out, right=atom, operator=BooleanOperator.AND)
    return out


def provider_cte(provider: InputProvider, name: str) -> CTE:
    """One row per distinct input value the provider holds, named by its
    concepts' ``safe_address``."""
    datasource = provider.datasource
    outputs = unique([c for _, c in provider.columns], "address")
    source = QueryDatasource(
        input_concepts=unique([*datasource.concepts, *outputs], "address"),
        output_concepts=outputs,
        datasources=[datasource],
        joins=[],
        source_map={c.address: {datasource} for c in datasource.concepts},
        grain=datasource.grain,
        base_datasource=datasource,
    )
    return CTE(
        name=name,
        source=source,
        output_columns=UniqueList(outputs),
        source_map={
            c.address: [datasource.safe_identifier] for c in datasource.concepts
        },
        grain=BuildGrain(components={c.address for c in outputs}),
        group_to_grain=True,
        condition=provider.condition,
        base_alias_override=datasource.safe_identifier,
    )


def bound_calls(address: Address, cte: CTE) -> list[Address]:
    """One bound address per input value ``cte`` reads: its pins alone, or
    each of the provider's values beside them once the query has run."""
    pinned = bind_address(address, cte)
    if not pinned.bound_columns:
        return [pinned]
    if cte.input_values is None:
        raise MissingSourceArgumentException(
            f"{address.location} is called once per input value of"
            f" {cte.input_provider.datasource.name if cte.input_provider else 'its join'},"
            " which are read when the query runs: its SQL exists only for an"
            " executed query."
        )
    return [bind_values(pinned, values) for values in cte.input_values]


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
            for bound in bound_calls(address, cte):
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
