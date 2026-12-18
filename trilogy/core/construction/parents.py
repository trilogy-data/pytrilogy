"""The concepts a derived concept reads, the ones that give it row
identity, and the purpose and keys they give it."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from trilogy.core.enums import Derivation, Purpose
from trilogy.core.functions.factory import function_args_to_output_purpose
from trilogy.core.models.author.concept import (
    Concept,
    ConceptRef,
    UndefinedConcept,
    get_concept_arguments,
)
from trilogy.core.models.author.conditions import (
    Between,
    Comparison,
    Conditional,
    Parenthetical,
)
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    CaseElse,
    CaseSimpleWhen,
    CaseWhen,
    Function,
    FunctionCallWrapper,
    NavigationWindowItem,
)
from trilogy.utility import unique

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment


def get_purpose_and_keys(
    purpose: Purpose | None,
    args: tuple[ConceptRef | Concept, ...] | None,
    environment: Environment,
) -> tuple[Purpose, set[str] | None]:
    local_purpose = purpose or function_args_to_output_purpose(args, environment)
    if local_purpose in (Purpose.PROPERTY, Purpose.METRIC) and args:
        keys = concept_list_to_keys(args, environment)
    else:
        keys = None
    return local_purpose, keys


def concept_list_to_keys(
    concepts: tuple[Concept | ConceptRef, ...], environment: Environment
) -> set[str]:
    final_keys: list[str] = []
    for concept in concepts:

        if isinstance(concept, ConceptRef):
            concept = environment.concepts[concept.address]
        if isinstance(concept, UndefinedConcept):
            continue
        # A derived value over a bare KEY is keyed by that key itself.
        if concept.is_own_key:
            final_keys.append(concept.address)
            continue
        if concept.keys:
            final_keys += list(concept.keys)
        elif concept.purpose != Purpose.PROPERTY:
            final_keys.append(concept.address)
    return set(final_keys)


def _get_relevant_parent_concepts(arg) -> tuple[list[ConceptRef], bool]:
    is_metric = False
    if isinstance(arg, Function):
        all = []
        for y in arg.arguments:
            refs, local_flag = get_relevant_parent_concepts(y)
            all += refs
            is_metric = is_metric or local_flag
        return all, is_metric
    elif isinstance(arg, AggregateWrapper) and not arg.by:
        return [], True
    elif isinstance(arg, AggregateWrapper) and arg.by:
        return [x.reference for x in arg.by], True
    elif isinstance(arg, (FunctionCallWrapper, Parenthetical)):
        return get_relevant_parent_concepts(arg.content)
    elif isinstance(arg, NavigationWindowItem):
        # A navigation window (lead/lag/...) emits one value per operand row, so
        # an expression wrapping it lives at the operand's grain (+ partition),
        # NOT its order-by. Flattening the order-by concept up as a grain parent
        # of a wrapping row-op descends it to its key -- a window `order by
        # date.week_seq` would drag the result down to date.id, finer than the
        # window actually lives at, blocking the round-into-window merge (q2.1).
        # The window's own grain still includes its order-by; only outer
        # inference excludes it.
        refs, flag = get_relevant_parent_concepts(arg.content)
        for item in arg.over:
            refs += get_relevant_parent_concepts(item)[0]
        return refs, flag
    elif isinstance(arg, (Comparison, Conditional)):
        left, lflag = get_relevant_parent_concepts(arg.left)
        right, rflag = get_relevant_parent_concepts(arg.right)
        return left + right, lflag or rflag
    elif isinstance(arg, Between):
        all = []
        flag = False
        for y in (arg.left, arg.low, arg.high):
            refs, local_flag = get_relevant_parent_concepts(y)
            all += refs
            flag = flag or local_flag
        return all, flag
    elif isinstance(arg, (CaseWhen, CaseSimpleWhen, CaseElse)):
        all = []
        flag = False
        for y in _case_arm_expressions(arg):
            refs, local_flag = get_relevant_parent_concepts(y)
            all += refs
            flag = flag or local_flag
        return all, flag
    return get_concept_arguments(arg), False


def _case_arm_expressions(arm: CaseWhen | CaseSimpleWhen | CaseElse) -> list[Any]:
    if isinstance(arm, CaseWhen):
        return [arm.comparison, arm.expr]
    if isinstance(arm, CaseSimpleWhen):
        return [arm.value_expr, arm.expr]
    return [arm.expr]


def get_relevant_parent_concepts(arg) -> tuple[list[ConceptRef], bool]:
    concepts, status = _get_relevant_parent_concepts(arg)
    return unique(concepts, "address"), status


def _is_query_grained(concept: Concept) -> bool:
    """An aggregate with no grain of its own takes the grain of whatever
    selects it. It contributes no row identity to an expression over it."""
    return not concept.grain.components and (
        concept.derivation == Derivation.AGGREGATE or concept.purpose == Purpose.METRIC
    )


def _row_parents(
    parent: Any, environment: Environment
) -> tuple[list[Concept], list[Concept], bool]:
    """The concepts an expression reads, the subset that give it row identity,
    and whether it is a metric. A query-grained aggregate makes it one by name
    (`order_count / len(region)`) exactly as inline (`count(order_id) /
    len(region)`): read as a row input instead, the expression lands in the
    select grain and the aggregate groups by the expression being built."""
    ref_args, is_metric = get_relevant_parent_concepts(parent)
    concrete_args = [environment.concepts[c.address] for c in ref_args]
    pkeys = [
        x
        for x in concrete_args
        if x.derivation != Derivation.CONSTANT and not _is_query_grained(x)
    ]
    is_metric = is_metric or any(_is_query_grained(x) for x in concrete_args)
    return concrete_args, pkeys, is_metric
