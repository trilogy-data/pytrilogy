"""The grain a list of concepts reduces to: the ones relevant to it, less
what the others' bindings determine."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any

from trilogy.core.enums import (
    Derivation,
    FunctionClass,
    FunctionType,
    Granularity,
    Purpose,
)
from trilogy.core.models.author.concept import (
    Concept,
    ConceptArgs,
    ConceptRef,
    Grain,
    UndefinedConcept,
)
from trilogy.core.models.author.conditions import (
    Comparison,
    Conditional,
    Parenthetical,
    SubselectComparison,
)
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    CaseElse,
    CaseWhen,
    Function,
    FunctionCallWrapper,
)
from trilogy.core.models.author.lineage import SubqueryItem
from trilogy.core.models.author.nested_windows import (
    _gather_nested_windows,
    _nested_window_grain_refs,
    _orderings,
    _subexpressions,
)
from trilogy.core.models.core import DataType

if TYPE_CHECKING:
    from trilogy.core.models.environment.environment import Environment


def atom_is_relevant(
    atom,
    others: list[Concept | ConceptRef],
    environment: Environment | None = None,
):

    if isinstance(atom, (ConceptRef, Concept)):
        # when we are looking at atoms, if there is a concept that is in others
        # return directly
        if atom.address in others:
            return False
        return concept_is_relevant(atom, others, environment)

    if isinstance(atom, AggregateWrapper) and not atom.by:
        return False
    elif isinstance(atom, AggregateWrapper):
        return any(atom_is_relevant(x, others, environment) for x in atom.by)

    elif isinstance(atom, Function):
        relevant = False
        for arg in atom.arguments:

            relevant = relevant or atom_is_relevant(arg, others, environment)
        return relevant
    elif isinstance(atom, FunctionCallWrapper):
        return any(
            [atom_is_relevant(atom.content, others, environment)]
            + [atom_is_relevant(x, others, environment) for x in atom.args]
        )
    elif isinstance(atom, CaseWhen):
        rval = atom_is_relevant(atom.expr, others, environment) or atom_is_relevant(
            atom.comparison, others, environment
        )
        return rval
    elif isinstance(atom, CaseElse):

        rval = atom_is_relevant(atom.expr, others, environment)
        return rval
    elif isinstance(atom, SubselectComparison):
        return atom_is_relevant(atom.left, others, environment)
    elif isinstance(atom, (Comparison, Conditional)):
        return atom_is_relevant(atom.left, others, environment) or atom_is_relevant(
            atom.right, others, environment
        )
    elif isinstance(atom, Parenthetical):
        return atom_is_relevant(atom.content, others, environment)
    elif isinstance(atom, ConceptArgs):
        # use atom is relevant here to trigger the early exit behavior for concepts in set
        return any(
            atom_is_relevant(x, others, environment) for x in atom.concept_arguments
        )

    return False


def concept_is_relevant(
    concept: Concept | ConceptRef,
    others: list[Concept | ConceptRef],
    environment: Environment | None = None,
) -> bool:
    if isinstance(concept, UndefinedConcept):
        return False
    if concept.datatype == DataType.UNKNOWN:
        return False

    if isinstance(concept, ConceptRef):
        if environment:
            concept = environment.concepts[concept.address]
        else:
            raise SyntaxError(
                "Require environment to determine relevance of ConceptRef"
            )
    other_addresses = {
        address
        for other in others
        for address in (
            environment.concepts[other.address].equivalent_addresses
            if isinstance(other, ConceptRef) and environment
            else (
                other.equivalent_addresses
                if isinstance(other, Concept)
                else {other.address}
            )
        )
    }
    if concept.derivation == Derivation.CONSTANT:
        return False
    if concept.is_aggregate and not (
        isinstance(concept.lineage, AggregateWrapper) and concept.lineage.by
    ):

        return False
    if (
        concept.purpose in (Purpose.PROPERTY, Purpose.METRIC)
        and concept.keys
        and all(c in other_addresses for c in concept.keys)
    ):
        return False
    if (
        concept.purpose == Purpose.KEY
        and concept.keys
        and all(c in other_addresses for c in concept.keys)
    ):
        return False
    # a rowset member of an aggregate is its own grain, not covered by itself
    if (
        concept.purpose in (Purpose.METRIC,)
        and not concept.grain.components & concept.equivalent_addresses
        and all(c in other_addresses for c in concept.grain.components)
    ):
        return False
    if (
        concept.derivation in (Derivation.BASIC,)
        and isinstance(concept.lineage, Function)
        and concept.lineage.operator == FunctionType.DATE_SPINE
    ):
        return True
    if concept.derivation in (Derivation.BASIC,) and isinstance(
        concept.lineage, (Function, CaseWhen)
    ):
        relevant = False
        for arg in concept.lineage.arguments:
            relevant = atom_is_relevant(arg, others, environment) or relevant
        return relevant
    if concept.derivation in (Derivation.BASIC,) and isinstance(
        concept.lineage, Parenthetical
    ):
        return atom_is_relevant(concept.lineage.content, others, environment)

    return concept.granularity != Granularity.SINGLE_ROW


def _grain_contribution(
    x: Concept,
    lookup: Callable[[str], Concept | None],
    environment: Environment | None,
    _seen: frozenset[str] = frozenset(),
) -> list[Concept]:
    """The concept(s) `x` contributes to a grain.

    - ALIAS: a rename of its source — recurse on the source so a window/grouping
      source is substituted the same way it would be if referenced directly
      (else an aliased window enters the grain as itself → build recursion).
    - WINDOW reading an aggregate: contribute the window's keys, not the
      output whose order_by aggregate would otherwise be grouped by this very
      output. Any other window is itself: a select groups by its value, and
      its keys would group by its inputs (`Windows.regroup_by_value_exact`).
    - BASIC wrapping a window AND referencing `grouping()`: a post-aggregation row
      label, not a grain key; contribute the nested window's partition/anchor keys
      (q70). A window-wrapping CASE without grouping (e.g. `top_x_by_metric`) is a
      legitimate bucketing key and is left untouched.
    - otherwise: itself.
    """
    if (
        x.lineage
        and isinstance(x.lineage, Function)
        and x.lineage.operator == FunctionType.ALIAS
        and environment
    ):
        arg = x.lineage.arguments[0]
        # an alias of an inline `(select ...)` contributes the subquery's rowset
        # output concept, exactly as a bare reference to it would
        if isinstance(arg, SubqueryItem):
            arg = arg.content
        if not isinstance(arg, (Concept, ConceptRef)):
            return [x]
        source = lookup(arg.address)
        if source is None or arg.address in _seen:
            return [x]
        return _grain_contribution(source, lookup, environment, _seen | {x.address})
    if (
        x.derivation == Derivation.WINDOW
        and x.keys
        and environment
        and reads_select_aggregate(x, lookup)
    ):
        return [c for kaddr in x.keys if (c := lookup(kaddr)) is not None]
    if (
        x.derivation == Derivation.BASIC
        and environment
        and _gather_nested_windows(x.lineage)
        and _references_grouping(x, environment)
    ):
        return [
            c
            for ref in _nested_window_grain_refs(x.lineage)
            if (c := lookup(ref.address)) is not None
        ]
    return [x]


def reads_select_aggregate(
    x: Concept,
    lookup: Callable[[str], Concept | None],
) -> bool:
    """Whether `x` reads an aggregate that inherits the select's grain, inline
    or named (a window ordered by `sum(y)`): the select cannot group by `x`.
    One `by` fixed keys (`sum(y) by g`) is evaluated at its own grain."""
    seen: set[int] = set()
    stack: list[Any] = [x.lineage]
    while stack:
        node = stack.pop()
        if node is None or isinstance(node, (str, int, float, bool)):
            continue
        if id(node) in seen:
            continue
        seen.add(id(node))
        if isinstance(node, (list, tuple)):
            stack.extend(node)
        elif isinstance(node, ConceptRef):
            concept = lookup(node.address)
            if concept is not None:
                stack.append(concept.lineage)
        elif isinstance(node, AggregateWrapper):
            # an aggregate `by` fixed keys has its own grain, not the select's
            if not node.by:
                return True
        elif (
            isinstance(node, Function)
            and node.operator in FunctionClass.AGGREGATE_FUNCTIONS.value
        ):
            return True
        else:
            stack.extend(_subexpressions(node) + _orderings(node))
    return False


def concepts_to_grain_concepts_ordered(
    concepts: Iterable[Concept | ConceptRef | str],
    environment: Environment | None,
    local_concepts: Mapping[str, Concept] | None = None,
) -> list[str]:
    raw: list[Concept] = []
    for c in concepts:
        if isinstance(c, Concept):
            raw.append(c)

        elif isinstance(c, ConceptRef) and environment:
            if local_concepts and c.address in local_concepts:
                raw.append(local_concepts[c.address])
            else:
                raw.append(environment.concepts[c.address])
        elif isinstance(c, str) and environment:
            if local_concepts and c in local_concepts:
                raw.append(local_concepts[c])
            else:
                raw.append(environment.concepts[c])
        else:
            raise ValueError(
                f"Unable to resolve input {c} without environment provided to concepts_to_grain call"
            )

    def _lookup(addr: str) -> Concept | None:
        if local_concepts and addr in local_concepts:
            return local_concepts[addr]  # type: ignore
        if environment:
            return environment.concepts.get(addr)
        return None

    preconcepts: list[Concept] = []
    for x in raw:
        preconcepts.extend(_grain_contribution(x, _lookup, environment))
    seen: set[str] = set()
    output: list[str] = []
    for sub in preconcepts:
        if seen & sub.equivalent_addresses:
            continue
        if not concept_is_relevant(sub, preconcepts, environment):  # type: ignore

            continue
        seen.add(sub.address)
        output.append(sub.address)
    return minimize_by_bindings(output, environment)


def _bindings_minimal(grain: Grain, environment: Environment) -> Grain:
    """A row expression's grain is the union of its inputs' grains, less what
    the rest of it determines: a property its keys do, and what datasource
    bindings do."""
    if len(grain.components) < 2:
        return grain
    kept = minimize_by_bindings(
        _without_keyed_properties(grain.component_order, environment), environment
    )
    return Grain(
        components=set(kept), component_order=kept, where_clause=grain.where_clause
    )


def _without_keyed_properties(
    components: list[str], environment: Environment
) -> list[str]:
    """`components` without a property whose keys are among the others (a tree's
    grid cell beside the tree)."""
    kept = list(components)
    for address in sorted(components):
        concept = environment.concepts.get(address)
        if (
            concept is not None
            and concept.purpose == Purpose.PROPERTY
            and concept.keys
            and concept.keys <= set(kept) - {address}
        ):
            kept.remove(address)
    return kept


def minimize_by_bindings(
    components: list[str], environment: Environment | None
) -> list[str]:
    """`components` without those the others' datasource bindings determine
    (a key a table binds beside its grain): they add no rows."""
    if environment is None:
        return components
    kept = list(components)
    for address in sorted(components):
        rest = set(kept) - {address}
        if rest and _binding_determined(rest, address, environment):
            kept.remove(address)
    return kept


def _binding_determined(rest: set[str], address: str, environment: Environment) -> bool:
    """`address` is bound beside `rest`, or is an aggregate `by` keys `rest`
    binds (`sum(x) by city` beside `tree_id`): one value per row of `rest`
    (`SelectGrain.by_value_is_no_grain_key`)."""
    if environment.binding_determines(rest, address):
        return True
    concept = environment.concepts.get(address)
    if (
        concept is None
        or not isinstance(concept.lineage, AggregateWrapper)
        or not concept.lineage.by
    ):
        return False
    keys = {c.address for c in concept.lineage.by}
    return all(k in rest or environment.binding_determines(rest, k) for k in keys)


def concepts_to_grain_concepts(
    concepts: Iterable[Concept | ConceptRef | str],
    environment: Environment | None,
    local_concepts: Mapping[str, Concept] | None = None,
) -> set[str]:
    return set(
        concepts_to_grain_concepts_ordered(
            concepts, environment=environment, local_concepts=local_concepts
        )
    )


def _contains_inline_grouping(node: Any) -> bool:
    """Structural scan for an inline `grouping()` Function anywhere under `node`.
    Stays within the expression tree (ConceptRef is a leaf) so a *named* grouping
    concept is not flagged — only an inline `grouping(...)` literal, which resolves
    its `by` to the enclosing select grain and so cannot sit in a grain key."""
    seen: set[int] = set()

    def walk(n: Any) -> bool:
        if n is None or isinstance(n, (str, int, float, bool, ConceptRef)):
            return False
        if id(n) in seen:
            return False
        seen.add(id(n))
        fn = n
        if isinstance(fn, FunctionCallWrapper):
            fn = fn.content
        if isinstance(fn, AggregateWrapper):
            fn = fn.function
        if isinstance(fn, Function) and fn.operator == FunctionType.GROUPING:
            return True
        for child in _subexpressions(n):
            if isinstance(child, (list, tuple)):
                if any(walk(item) for item in child):
                    return True
            elif child is not None and walk(child):
                return True
        return False

    return walk(node)


def _window_internals_reference_grouping(lineage: Any) -> bool:
    """True when an inline `grouping()` is nested in a window's `over` (partition)
    or `order_by`. `_gather_nested_windows` deliberately stops at each window and a
    concept's `concept_arguments` flatten a partition expression down to its leaf
    refs, so `partition by grouping(...)` is otherwise invisible to the
    self-reference guard (q70 RecursionError on a CASE-wrapped window whose
    partition — not whose branch/condition — carries the grouping)."""
    for window in _gather_nested_windows(lineage):
        targets = list(window.over or [])
        targets.extend(window.order_by or [])
        if any(_contains_inline_grouping(t) for t in targets):
            return True
    return False


def _references_grouping(concept: Concept, environment: Environment) -> bool:
    """True when `concept` transitively references a `grouping()` aggregate. Such
    a concept is a post-GROUP-BY row label whose `grouping()` resolves its `by` to
    the enclosing select grain — so it cannot itself be a grain key without a
    self-reference (q70)."""
    seen: set[str] = set()

    def walk(node: Concept) -> bool:
        lineage: Any = node.lineage
        if isinstance(lineage, FunctionCallWrapper):
            lineage = lineage.content
        if isinstance(lineage, AggregateWrapper):
            lineage = lineage.function
        if isinstance(lineage, Function) and lineage.operator == FunctionType.GROUPING:
            return True
        if node.lineage is None:
            return False
        for ref in node.concept_arguments:
            if ref.address in seen:
                continue
            seen.add(ref.address)
            child = environment.concepts.get(ref.address)
            if child is not None and walk(child):
                return True
        return False

    return walk(concept) or _window_internals_reference_grouping(concept.lineage)
