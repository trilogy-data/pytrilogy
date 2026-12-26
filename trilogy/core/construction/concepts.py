from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING, Any

from trilogy.core.construction.functions import (
    agg_wrapper_to_concept,
    comparison_to_concept,
    constant_to_concept,
    function_to_concept,
    group_function_to_concept,
    subselect_to_concept,
)
from trilogy.core.construction.nullability import get_lineage_modifiers
from trilogy.core.construction.parents import get_purpose_and_keys
from trilogy.core.construction.windows import (
    _carried_by_stream,
    _frame_ref_grain,
    _numbering_window_to_concept,
    _window_order_refs,
)
from trilogy.core.enums import (
    Derivation,
    FunctionType,
    Granularity,
    Purpose,
    WindowType,
)
from trilogy.core.models.author.concept import (
    Concept,
    ConceptRef,
    Grain,
    Metadata,
    UndefinedConcept,
)
from trilogy.core.models.author.conditions import (
    Between,
    Comparison,
    Conditional,
    Parenthetical,
)
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    FilterItem,
    Function,
    FunctionCallWrapper,
    NavigationWindowItem,
    NumberingWindowItem,
    WindowItem,
)
from trilogy.core.models.author.lineage import SubqueryItem, SubselectItem
from trilogy.core.models.author.naming import generate_concept_name
from trilogy.core.models.author.nested_windows import _window_over_refs
from trilogy.core.models.author.select_grain import (
    reads_bare_aggregate,
    with_total_grain,
)
from trilogy.core.models.core import DataType, ListWrapper, MapWrapper, arg_to_datatype

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment
if TYPE_CHECKING:
    from trilogy.core.models.author.naming import ArbitraryInput

ARBITRARY_INPUTS = (
    AggregateWrapper
    | FunctionCallWrapper
    | WindowItem
    | FilterItem
    | SubselectItem
    | Function
    | Parenthetical
    | ListWrapper
    | MapWrapper
    | Comparison
    | Conditional
    | Between
    | int
    | float
    | str
    | date
    | bool
)


def unwrap_transformation(
    input: ArbitraryInput,
    environment: Environment,
) -> (
    Function
    | FilterItem
    | WindowItem
    | AggregateWrapper
    | FunctionCallWrapper
    | Parenthetical
    | SubselectItem
):
    if isinstance(input, (Function, AggregateWrapper)):
        return input
    elif isinstance(input, ConceptRef):
        concept = environment.concepts[input.address]
        return Function(
            operator=FunctionType.ALIAS,
            output_datatype=concept.datatype,
            output_purpose=concept.purpose,
            arguments=[input],
        )
    elif isinstance(
        input,
        (FilterItem, WindowItem, FunctionCallWrapper, Parenthetical, SubselectItem),
    ):
        return input
    elif isinstance(input, SubqueryItem):
        # A scalar `(select ...)` IS its single rowset output, so it aliases
        # that concept. It must not fall through to the CONSTANT wrapper below —
        # that relabels the subquery as a literal, and the outer select then
        # re-resolves the subquery's expression against its own scope, silently
        # dropping the subquery's filter and grain. Alias the SubqueryItem
        # itself rather than its `content`: build lowers the item to the rowset
        # concept, while the renderer still sees it and reproduces the inline
        # `(select ...)` form instead of leaking the synthetic `_subquery_*`.
        concept = environment.concepts[input.content.address]
        return Function(
            operator=FunctionType.ALIAS,
            output_datatype=concept.datatype,
            output_purpose=concept.purpose,
            arguments=[input],  # type: ignore[list-item]
        )
    elif isinstance(input, (Comparison, Conditional, Between)):
        # A predicate (`x > 5`, `x in other`, `a and b`, `x between 1 and 5`)
        # references real concepts, so it must not fall through to the
        # CONSTANT wrapper below — that mislabels the derived column as a
        # literal: a downstream `flag = true` constant-folds to `1 = 0`, and a
        # rowset never carries the concepts it reads. Route it through the
        # parenthetical path (the form a user would write with explicit
        # parens), which the build pipeline handles correctly. Covers
        # SubselectComparison (a Comparison subclass).
        return Parenthetical(content=input)
    else:
        return Function(
            operator=FunctionType.CONSTANT,
            output_datatype=arg_to_datatype(input),
            output_purpose=Purpose.CONSTANT,
            arguments=[input],
        )


def filter_item_to_concept(
    parent: FilterItem,
    name: str,
    namespace: str,
    environment: Environment,
    metadata: Metadata | None = None,
) -> Concept:
    fmetadata = metadata or Metadata()
    fallback_keys = set()
    if isinstance(parent.content, ConceptRef):
        cparent = environment.concepts[parent.content.address]
        fallback_keys = {cparent.address}
    elif isinstance(
        parent.content,
        (
            FilterItem,
            AggregateWrapper,
            FunctionCallWrapper,
            WindowItem,
            Function,
            ListWrapper,
            MapWrapper,
            int,
            str,
            float,
        ),
    ):
        cparent = arbitrary_to_concept(parent.content, environment, namespace=namespace)

    else:
        raise NotImplementedError(
            f"Filter item with non ref content {parent.content} ({type(parent.content)}) not yet supported"
        )
    modifiers = get_lineage_modifiers(parent, environment)
    grain = cparent.grain if cparent.purpose == Purpose.PROPERTY else Grain()
    granularity = cparent.granularity
    if (
        grain.abstract
        and (
            cparent.purpose == Purpose.CONSTANT
            # a written total; a bare aggregate takes the select's grain later
            or (
                cparent.granularity == Granularity.SINGLE_ROW
                and not reads_bare_aggregate(parent.content, environment)
            )
        )
    ) or (
        cparent.derivation == Derivation.BASIC and cparent.purpose == Purpose.PROPERTY
    ):
        # A filter over a grainless *constant* (`1 ? cond`) still produces a
        # distinct CASE-mask per row of the condition's row-grain args, so it must
        # carry that grain (descended to keys — the mask varies per row, not per
        # distinct property value). Otherwise `sum(1 ? cond)` treats the mask as a
        # single-row constant and dedups it to one row, collapsing the count.
        # A DERIVED row expression (`gid_label <- group_id + 0`) is the same
        # case: its mask varies per condition row, and counting it must range
        # over the row population — exactly the plan its anonymous inline
        # spelling (`count(group_id + 0 ? cond)`) already gets. Narrowing to
        # the content's own key grain dedups the rows and re-joins the mask at
        # the wrong grain. A bare key/property content keeps its own row grain:
        # a KEY's filtered count ranges over the key's domain by design.
        cond_key_addrs: list[str] = []
        for ref in parent.where.row_arguments:
            if ref.address not in environment.concepts:
                continue
            cond_concept = environment.concepts[ref.address]
            if cond_concept.derivation in (Derivation.CONSTANT, Derivation.AGGREGATE):
                continue
            cond_key_addrs += (
                list(cond_concept.keys) if cond_concept.keys else [cond_concept.address]
            )
        base_components = [] if grain.abstract else list(grain.components)
        cond_grain = Grain.from_concepts(
            base_components + cond_key_addrs, environment=environment
        )
        if not cond_grain.abstract and cond_grain.components != grain.components:
            grain = cond_grain
            granularity = Granularity.MULTI_ROW
            fallback_keys = set(cond_grain.components)
    return Concept(
        name=name,
        datatype=cparent.datatype,
        purpose=Purpose.PROPERTY,
        lineage=parent,
        metadata=fmetadata,
        namespace=namespace,
        # filtered copies cannot inherit keys
        keys=(cparent.keys if cparent.purpose == Purpose.PROPERTY else fallback_keys),
        grain=grain,
        modifiers=modifiers,
        derivation=Derivation.FILTER,
        granularity=granularity,
    )


def _navigation_window_to_concept(
    parent: NavigationWindowItem,
    name: str,
    namespace: str,
    environment: Environment,
    metadata: Metadata,
) -> Concept:
    bcontent = _navigation_content_concept(parent, namespace, environment)
    if isinstance(bcontent, UndefinedConcept):
        return UndefinedConcept(address=f"{namespace}.{name}", metadata=metadata)
    over_refs = _window_over_refs(list(parent.over))
    order_refs = _window_order_refs(parent, environment)
    if bcontent.purpose == Purpose.METRIC:
        local_purpose, keys = get_purpose_and_keys(None, (bcontent,), environment)
    else:
        local_purpose = Purpose.PROPERTY
        # an ordered frame reads its neighbours: `lag(x)` is no function of `x`
        # (`Windows.lag_reads_rows_not_values`)
        keys = Grain.from_concepts(
            [bcontent.address] + [y.address for y in over_refs + order_refs],
            environment,
        ).components
    final_grain = _navigation_window_grain(
        bcontent, list(over_refs) + order_refs, environment
    )
    modifiers = get_lineage_modifiers(parent, environment)
    if parent.type in (WindowType.COUNT, WindowType.COUNT_DISTINCT):
        datatype: Any = DataType.INTEGER
    else:
        datatype = bcontent.datatype
    return Concept(
        name=name,
        datatype=datatype,
        purpose=local_purpose,
        lineage=parent,
        metadata=metadata,
        grain=final_grain,
        namespace=namespace,
        keys=keys,
        modifiers=modifiers,
        derivation=Derivation.WINDOW,
        granularity=bcontent.granularity,
    )


def _navigation_content_concept(
    parent: NavigationWindowItem, namespace: str, environment: Environment
) -> Concept:
    if isinstance(
        parent.content,
        (
            FilterItem,
            AggregateWrapper,
            FunctionCallWrapper,
            WindowItem,
            Function,
            ListWrapper,
            MapWrapper,
            int,
            str,
            float,
        ),
    ):
        return arbitrary_to_concept(parent.content, environment, namespace=namespace)
    if isinstance(parent.content, ConceptRef):
        return environment.concepts[parent.content.address]
    raise NotImplementedError(
        f"Navigation window function with content type {type(parent.content)} not yet supported"
    )


def _navigation_window_grain(
    bcontent: Concept, frame_refs: list, environment: Environment
) -> Grain:
    # A navigation window (lead/lag) emits one value per input row, so its
    # grain is the operand's grain — not the operand itself. Embedding the
    # operand (e.g. an aggregate metric) would give every window over the
    # same rowset a distinct grain (operand differs per window) and block
    # them from sharing a scan. Recurse to the operand's actual grain,
    # falling back to the operand when it has none (a bare key/property).
    if bcontent.grain and bcontent.grain.components:
        operand_grain: list = list(bcontent.grain.components)
    else:
        operand_grain = [bcontent.output]
    # The row stream is the operand's grain; a partition/order ref the stream
    # does not carry brings its own grain keys, so a frame property over tied
    # values cannot collapse distinct rows. `lag(distinct x)` keys the stream
    # on x's values instead.
    stream = {c if isinstance(c, str) else c.address for c in operand_grain}
    grain_components = list(operand_grain)
    for ref in frame_refs:
        if not _carried_by_stream(ref, stream, environment):
            grain_components += sorted(_frame_ref_grain(ref, environment))
    return Grain.from_concepts(grain_components, environment)


def window_item_to_concept(
    parent: WindowItem,
    name: str,
    namespace: str,
    environment: Environment,
    metadata: Metadata | None = None,
) -> Concept:
    fmetadata = metadata or Metadata()
    if isinstance(parent, NumberingWindowItem):
        return _numbering_window_to_concept(
            parent, name, namespace, environment, fmetadata
        )
    if isinstance(parent, NavigationWindowItem):
        return _navigation_window_to_concept(
            parent, name, namespace, environment, fmetadata
        )
    raise NotImplementedError(f"Unknown window item type {type(parent)}")


def parenthetical_to_concept(
    parent: Parenthetical,
    name: str,
    namespace: str,
    environment: Environment,
    metadata: Metadata | None = None,
) -> Concept:
    if isinstance(parent.content, ConceptRef):
        # a parenthetical wrapping a bare concept reference is a no-op; treat it
        # exactly like the reference itself (aliased to `name` if one was given)
        return arbitrary_to_concept(
            unwrap_transformation(parent.content, environment),
            environment,
            namespace,
            name,
            metadata,
        )
    if isinstance(
        parent.content,
        ARBITRARY_INPUTS,
    ):

        return arbitrary_to_concept(
            parent.content, environment, namespace, name, metadata
        )
    raise NotImplementedError(
        f"Parenthetical with non-supported content {parent.content} ({type(parent.content)}) not yet supported"
    )


def arbitrary_to_concept(
    parent: ArbitraryInput,
    environment: Environment,
    namespace: str | None = None,
    name: str | None = None,
    metadata: Metadata | None = None,
) -> Concept:
    concept = _expression_to_concept(parent, environment, namespace, name, metadata)
    return (
        with_total_grain(concept, environment)
        if isinstance(concept, Concept)
        else concept
    )


def _expression_to_concept(
    parent: ArbitraryInput,
    environment: Environment,
    namespace: str | None,
    name: str | None,
    metadata: Metadata | None,
) -> Concept:
    namespace = namespace or environment.namespace

    # Keep the wrapper as the concept lineage so the author-time syntax
    # `@fn(...)` round-trips through the renderer. The build phase strips it
    # via `_build_function_call_wrapper`, so semantics are unchanged. Author-
    # layer code that pattern-matches on lineage must look through the
    # wrapper (e.g. `unwrap_function_call_wrapper`).
    if isinstance(parent, FunctionCallWrapper):
        inner = arbitrary_to_concept(
            parent.content, environment, namespace, name or parent.name, metadata  # type: ignore
        )
        inner.lineage = FunctionCallWrapper(
            content=inner.lineage,  # type: ignore[arg-type]
            name=parent.name,
            args=parent.args,
        )
        return inner

    # Generate name if not provided
    if not name:
        name = generate_concept_name(parent)

    if isinstance(parent, AggregateWrapper):
        return agg_wrapper_to_concept(
            parent, namespace, name, metadata=metadata, environment=environment
        )
    elif isinstance(parent, WindowItem):
        return window_item_to_concept(
            parent,
            name,
            namespace,
            environment=environment,
            metadata=metadata,
        )
    elif isinstance(parent, FilterItem):
        return filter_item_to_concept(
            parent,
            name,
            namespace,
            environment=environment,
            metadata=metadata,
        )
    elif isinstance(parent, Function):
        if parent.operator == FunctionType.GROUP:
            return group_function_to_concept(
                parent,
                name,
                environment=environment,
                namespace=namespace,
                metadata=metadata,
            )
        return function_to_concept(
            parent,
            name,
            metadata=metadata,
            environment=environment,
            namespace=namespace,
        )
    elif isinstance(parent, SubselectItem):
        return subselect_to_concept(parent, name, namespace, environment, metadata)
    elif isinstance(parent, ListWrapper):
        return constant_to_concept(parent, name, namespace, metadata)
    elif isinstance(parent, Parenthetical):
        return parenthetical_to_concept(parent, name, namespace, environment, metadata)
    elif isinstance(parent, (Comparison, Conditional, Between)):
        return comparison_to_concept(parent, name, namespace, environment, metadata)
    else:
        return constant_to_concept(parent, name, namespace, metadata)  # type: ignore[arg-type]
