"""A concept derived from a function, an aggregate, a comparison, a
constant or a subselect."""

from __future__ import annotations

from datetime import date, datetime
from typing import TYPE_CHECKING

from trilogy.core.constants import ALL_ROWS_ADDRESS, UNNEST_ORDINAL_PREFIX
from trilogy.core.construction.nullability import get_lineage_modifiers
from trilogy.core.construction.parents import (
    _row_parents,
    get_purpose_and_keys,
    get_relevant_parent_concepts,
)
from trilogy.core.enums import (
    Derivation,
    FunctionClass,
    FunctionType,
    Granularity,
    Purpose,
)
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.author.concept import Concept, ConceptRef, Grain, Metadata
from trilogy.core.models.author.conditions import Between, Comparison, Conditional
from trilogy.core.models.author.functions import AggregateWrapper, Function
from trilogy.core.models.author.grain_reduction import _bindings_minimal
from trilogy.core.models.author.lineage import RowsetItem, SubselectItem
from trilogy.core.models.core import (
    DataType,
    ListWrapper,
    MapWrapper,
    TupleWrapper,
    arg_to_datatype,
)
from trilogy.core.models.derivation import (
    calculate_granularity,
    lineage_has_inline_aggregate,
)

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment


def constant_to_concept(
    parent: ListWrapper | TupleWrapper | MapWrapper | float | str | date | datetime,
    name: str,
    namespace: str,
    metadata: Metadata | None = None,
) -> Concept:
    const_function: Function = Function(
        operator=FunctionType.CONSTANT,
        output_datatype=arg_to_datatype(parent),
        output_purpose=Purpose.CONSTANT,
        arguments=[parent],
    )
    # assert const_function.arguments[0] == parent, f'{const_function.arguments[0]} != {parent}, {type(const_function.arguments[0])} != {type(parent)}'
    fmetadata = metadata or Metadata()
    return Concept(
        name=name,
        datatype=const_function.output_datatype,
        purpose=Purpose.CONSTANT,
        granularity=Granularity.SINGLE_ROW,
        derivation=Derivation.CONSTANT,
        lineage=const_function,
        grain=Grain(),
        namespace=namespace,
        metadata=fmetadata,
    )


def group_function_to_concept(
    parent: Function,
    name: str,
    environment: Environment,
    namespace: str | None = None,
    metadata: Metadata | None = None,
):
    pkeys: list[Concept] = []
    namespace = namespace or environment.namespace
    is_metric = False
    ref_args, is_metric = get_relevant_parent_concepts(parent)
    concrete_args = [environment.concepts[c.address] for c in ref_args]
    pkeys += [x for x in concrete_args if x.derivation != Derivation.CONSTANT]
    modifiers = get_lineage_modifiers(parent, environment)
    key_grain: list[str] = []
    for x in pkeys:
        # for a group to, if we have a dynamic metric, ignore it
        # it will end up with the group target grain
        if x.purpose == Purpose.METRIC and not x.keys:
            continue
        # metrics will group to keys, so do no do key traversal
        elif is_metric:
            key_grain.append(x.address)
        else:
            key_grain.append(x.address)
    keys = set(key_grain)

    grain = Grain.from_concepts(keys, environment)
    if is_metric:
        purpose = Purpose.METRIC
    elif parent.operator in FunctionClass.ONE_TO_MANY.value:
        purpose = parent.output_purpose
    elif not pkeys:
        purpose = Purpose.CONSTANT
    else:
        purpose = parent.output_purpose
    fmetadata = metadata or Metadata()
    granularity = Granularity.MULTI_ROW

    if grain is not None:
        # deduplicte
        grain = Grain.from_concepts(grain.components, environment)

        r = Concept(
            name=name,
            datatype=parent.output_datatype,
            purpose=purpose,
            lineage=parent,
            namespace=namespace,
            keys=keys,
            modifiers=modifiers,
            grain=grain,
            metadata=fmetadata,
            derivation=Derivation.GROUP_TO,
            granularity=granularity,
        )
        return r

    return Concept(
        name=name,
        datatype=parent.output_datatype,
        purpose=purpose,
        lineage=parent,
        namespace=namespace,
        keys=keys,
        modifiers=modifiers,
        metadata=fmetadata,
        derivation=Derivation.BASIC,
        granularity=granularity,
    )


def _alias_target_cycles(
    new_address: str,
    source: ConceptRef,
    environment: Environment,
    _depth: int = 0,
) -> bool:
    """True if renaming ``source`` to ``new_address`` would close a reference
    cycle — i.e. ``source`` already resolves (through a rowset wrapper or a
    further rename) back to ``new_address``.

    Trigger: a `union(...)`/rowset whose aligned output is named ``foo`` lives
    at ``local.foo``; the rowset re-exposes it as ``rs.foo`` with lineage
    ``Rowset(content=local.foo)``. An outer `rs.foo as foo` then redefines
    ``local.foo`` as ``alias(rs.foo)`` → ``local.foo`` references ``rs.foo``
    references ``local.foo``. Build-time recursion can't catch this (each union
    arm re-materializes the environment under a fresh factory stack), so reject
    it here with an actionable message."""
    if _depth > 10:
        return False
    if source.address == new_address:
        return True
    concept = environment.concepts.get(source.address)
    if concept is None or concept.lineage is None:
        return False
    lineage = concept.lineage
    if isinstance(lineage, RowsetItem):
        return _alias_target_cycles(
            new_address, lineage.content, environment, _depth + 1
        )
    if isinstance(lineage, Function) and lineage.operator == FunctionType.ALIAS:
        arg = lineage.arguments[0]
        if isinstance(arg, ConceptRef):
            return _alias_target_cycles(new_address, arg, environment, _depth + 1)
    return False


def unnest_ordinal(name: str, namespace: str, environment: Environment) -> Concept:
    """The virtual position key of unnest output `name`: an element is keyed by
    its parent row's keys and its position in that row's list, never by the
    parent's keys alone."""
    address = f"{namespace}.{UNNEST_ORDINAL_PREFIX}{name}"
    existing = environment.concepts.data.get(address)
    if isinstance(existing, Concept):
        return existing
    ordinal = Concept(
        name=f"{UNNEST_ORDINAL_PREFIX}{name}",
        namespace=namespace,
        datatype=DataType.INTEGER,
        purpose=Purpose.KEY,
        granularity=Granularity.MULTI_ROW,
    )
    if not environment.frozen:
        environment.add_concept(ordinal, force=True)
    return ordinal


def _reject_self_rename(
    parent: Function, name: str, namespace: str, environment: Environment
) -> None:
    """An ALIAS may not rename a concept back to one it is derived from."""
    source = parent.arguments[0]
    if not isinstance(source, ConceptRef) or not _alias_target_cycles(
        f"{namespace}.{name}", source, environment
    ):
        return
    existing = environment.concepts.get(f"{namespace}.{name}")
    where = ""
    if (
        existing is not None
        and existing.metadata is not None
        and existing.metadata.line_number is not None
    ):
        where = f" (defined at line {existing.metadata.line_number})"
    raise InvalidSyntaxException(
        f"Output column '{name}' renames '{source.address}' back to the "
        f"name of an existing concept '{name}'{where} that "
        f"'{source.address}' is derived from, so the rename refers back to "
        f"itself. Use a distinct output name (e.g. '{name}_out')."
    )


def _function_key_grain(pkeys: list[Concept], is_metric: bool) -> list[str]:
    key_grain: list[str] = []
    for x in pkeys:
        # metrics will group to keys, so do not do key traversal
        if is_metric or x.is_own_key:
            key_grain.append(x.address)
        # otherwse, for row ops, assume keys are transitive
        elif x_keys := x.keys:
            key_grain += [*x_keys]
        else:
            key_grain.append(x.address)
    return key_grain


def _function_purpose(
    parent: Function, pkeys: list[Concept], is_metric: bool
) -> Purpose:
    if is_metric:
        return Purpose.METRIC
    elif parent.operator in FunctionClass.ONE_TO_MANY.value:
        return parent.output_purpose
    elif not pkeys:
        return Purpose.CONSTANT
    return parent.output_purpose


def _function_derivation(
    parent: Function, grain: Grain | None, concrete_args: list[Concept]
) -> tuple[Derivation, Granularity]:
    if parent.operator in FunctionClass.AGGREGATE_FUNCTIONS.value:
        if (
            grain
            and grain.components
            and all(x == ALL_ROWS_ADDRESS for x in grain.components)
        ):
            return Derivation.AGGREGATE, Granularity.SINGLE_ROW
        return Derivation.AGGREGATE, Granularity.MULTI_ROW
    elif parent.operator == FunctionType.UNION:
        return Derivation.UNION, Granularity.MULTI_ROW
    elif parent.operator in FunctionClass.ONE_TO_MANY.value:
        return Derivation.UNNEST, Granularity.MULTI_ROW
    elif parent.operator == FunctionType.RECURSE_EDGE:
        return Derivation.RECURSIVE, Granularity.MULTI_ROW
    elif (
        parent.operator in FunctionClass.SINGLE_ROW.value
        or all(x.derivation == Derivation.CONSTANT for x in concrete_args)
        and not lineage_has_inline_aggregate(parent)
    ):
        return Derivation.CONSTANT, Granularity.SINGLE_ROW
    # single-row inputs (e.g. grainless aggregates) combine to a single row;
    # a grand-total (abstract) grain reached BY AGGREGATION is single-row even
    # when the flattened concrete args look multi-row (e.g. sum(x)/greatest(
    # sum(1),1) whose args flatten to the raw columns). Gate on an inline
    # aggregate so an abstract grain from a multi-row UNION/bag passthrough
    # stays multi-row. Mirrors calculate_granularity.
    if (
        grain is not None and grain.abstract and lineage_has_inline_aggregate(parent)
    ) or (
        concrete_args
        and all(x.granularity == Granularity.SINGLE_ROW for x in concrete_args)
    ):
        return Derivation.BASIC, Granularity.SINGLE_ROW
    return Derivation.BASIC, Granularity.MULTI_ROW


def function_to_concept(
    parent: Function,
    name: str,
    environment: Environment,
    namespace: str | None = None,
    metadata: Metadata | None = None,
) -> Concept:
    namespace = namespace or environment.namespace
    if parent.operator == FunctionType.ALIAS:
        _reject_self_rename(parent, name, namespace, environment)
    concrete_args, pkeys, is_metric = _row_parents(parent, environment)
    grain: Grain | None = Grain()
    for x in pkeys:
        grain += x.grain
    if grain is not None:
        grain = _bindings_minimal(grain, environment)
    if parent.operator in FunctionClass.ONE_TO_MANY.value:
        # if the function will create more rows, we don't know what grain this is at
        grain = None
    modifiers = get_lineage_modifiers(parent, environment)
    keys = Grain.from_concepts(
        set(_function_key_grain(pkeys, is_metric)), environment
    ).components
    if parent.operator in FunctionClass.ONE_TO_MANY.value:
        keys = keys | {unnest_ordinal(name, namespace, environment).address}
    # A metric's grain is the grouping grain it's aggregated to (its keys),
    # not the union of those keys' own grains — summing x.grain descends a
    # property grouping key like week_seq down to its key (date.id), finer
    # than the metric actually lives at. keys already holds the grouping
    # addresses.
    if is_metric and grain is not None:
        grain = Grain.from_concepts(keys, environment)
    derivation, granularity = _function_derivation(parent, grain, concrete_args)
    return Concept(
        name=name,
        datatype=parent.output_datatype,
        purpose=_function_purpose(parent, pkeys, is_metric),
        lineage=parent,
        namespace=namespace,
        keys=keys,
        modifiers=modifiers,
        metadata=metadata or Metadata(),
        derivation=derivation,
        granularity=granularity,
        # None, the field's default: the concept derives its own
        grain=grain,  # type: ignore[arg-type]
    )


def agg_wrapper_to_concept(
    parent: AggregateWrapper,
    namespace: str,
    name: str,
    environment: Environment,
    metadata: Metadata | None = None,
) -> Concept:
    # `by` items must be concept refs by the time we get here — the
    # ``aggregate_paren_by`` rule materializes expressions to virtual concepts
    # so that grain/keys can be computed against a stable address. Window
    # ``partition by`` keeps raw expressions because windows don't redefine
    # grain; aggregates do.
    by_refs: list[ConceptRef | Concept] = list(parent.by) if parent.by else []
    _, keys = get_purpose_and_keys(
        Purpose.METRIC, tuple(by_refs) if by_refs else None, environment=environment
    )
    # anything grouped to a grain should be a property
    # at that grain
    fmetadata = metadata or Metadata()
    aggfunction = parent.function
    modifiers = get_lineage_modifiers(parent, environment)
    grain = Grain.from_concepts(by_refs, environment) if by_refs else Grain()
    granularity = calculate_granularity(Derivation.AGGREGATE, grain, parent)

    out = Concept(
        name=name,
        datatype=aggfunction.output_datatype,
        purpose=Purpose.METRIC,
        metadata=fmetadata,
        lineage=parent,
        grain=grain,
        namespace=namespace,
        keys={x.address for x in by_refs} if by_refs else keys,
        modifiers=modifiers,
        derivation=Derivation.AGGREGATE,
        granularity=granularity,
    )
    for x in parent.function.concept_arguments:
        if x.address == out.address:
            raise InvalidSyntaxException(
                f"Aggregate concept {out.address} cannot reference itself. If defining a new concept in a select, use a new name."
            )
    return out


def subselect_to_concept(
    parent: SubselectItem,
    name: str,
    namespace: str,
    environment: Environment,
    metadata: Metadata | None = None,
) -> Concept:
    fmetadata = metadata or Metadata()
    namespace = namespace or environment.namespace
    concrete_args = [environment.concepts[c.address] for c in parent.concept_arguments]
    pkeys: list[Concept] = [
        x
        for x in concrete_args
        if x.derivation != Derivation.CONSTANT
        and not (x.derivation == Derivation.AGGREGATE and not x.grain.components)
    ]
    grain: Grain = Grain()
    for x in pkeys:
        grain += x.grain
    if grain is not None:
        grain = _bindings_minimal(grain, environment)
    modifiers = get_lineage_modifiers(parent, environment)
    key_grain: list[str] = []
    for x in pkeys:
        if x.keys:
            key_grain += [*x.keys]
        else:
            key_grain.append(x.address)
    keys = Grain.from_concepts(set(key_grain), environment).components
    return Concept(
        name=name,
        datatype=parent.output_datatype,
        purpose=Purpose.PROPERTY,
        derivation=Derivation.SUBSELECT,
        lineage=parent,
        namespace=namespace,
        keys=keys,
        modifiers=modifiers,
        grain=grain,
        metadata=fmetadata,
        granularity=Granularity.MULTI_ROW,
    )


def comparison_to_concept(
    parent: Comparison | Conditional | Between,
    name: str,
    namespace: str,
    environment: Environment,
    metadata: Metadata | None = None,
):
    fmetadata = metadata or Metadata()

    pkeys: list[Concept] = []
    namespace = namespace or environment.namespace
    concrete_args, row_parents, is_metric = _row_parents(parent, environment)
    pkeys += row_parents
    grain: Grain | None = Grain()
    for x in pkeys:
        grain += x.grain
    if grain is not None:
        grain = _bindings_minimal(grain, environment)
    # Conditional/Between have no comparison operator; only a Comparison can
    # carry a row-expanding one.
    if (
        isinstance(parent, Comparison)
        and parent.operator in FunctionClass.ONE_TO_MANY.value
    ):
        # if the function will create more rows, we don't know what grain this is at
        grain = None
    modifiers = get_lineage_modifiers(parent, environment)
    key_grain: list[str] = []
    for x in pkeys:
        # metrics will group to keys, so do not do key traversal
        if is_metric or x.is_own_key:
            key_grain.append(x.address)
        # otherwse, for row ops, assume keys are transitive
        elif x_keys := x.keys:
            key_grain += [*x_keys]
        else:
            key_grain.append(x.address)
    keys = set(key_grain)
    if is_metric:
        purpose = Purpose.METRIC
    elif not pkeys:
        purpose = Purpose.CONSTANT
    else:
        purpose = Purpose.PROPERTY
    fmetadata = metadata or Metadata()

    if grain is not None:
        r = Concept(
            name=name,
            datatype=parent.output_datatype,
            purpose=purpose,
            lineage=parent,
            namespace=namespace,
            keys=keys,
            modifiers=modifiers,
            grain=grain,
            metadata=fmetadata,
            derivation=Derivation.BASIC,
            granularity=(
                Granularity.SINGLE_ROW
                if (grain.abstract and lineage_has_inline_aggregate(parent))
                or all(x.granularity == Granularity.SINGLE_ROW for x in concrete_args)
                else Granularity.MULTI_ROW
            ),
        )
        return r

    return Concept(
        name=name,
        datatype=parent.output_datatype,
        purpose=purpose,
        lineage=parent,
        namespace=namespace,
        keys=keys,
        modifiers=modifiers,
        metadata=fmetadata,
        derivation=Derivation.BASIC,
        granularity=Granularity.MULTI_ROW,
    )
