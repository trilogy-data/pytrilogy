import math
from collections.abc import Callable, Iterable, Mapping
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from trilogy.constants import DEFAULT_NAMESPACE, VIRTUAL_CONCEPT_PREFIX, MagicConstants
from trilogy.core.casts import cast_introduces_null
from trilogy.core.constants import ALL_ROWS_ADDRESS, UNNEST_ORDINAL_PREFIX
from trilogy.core.enums import (
    NEVER_NULL_FUNCTIONS,
    NULL_INTRODUCING_FUNCTIONS,
    ZERO_DIVISOR_FUNCTIONS,
    ComparisonOperator,
    Derivation,
    FunctionClass,
    FunctionType,
    Granularity,
    InfiniteFunctionArgs,
    Modifier,
    Purpose,
    WindowType,
)
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.functions.factory import function_args_to_output_purpose
from trilogy.core.like_patterns import literal_value, matches_any
from trilogy.core.models.author.concept import (
    Concept,
    ConceptArgs,
    ConceptRef,
    Grain,
    Metadata,
    UndefinedConcept,
    get_concept_arguments,
)
from trilogy.core.models.author.conditions import (
    Between,
    Comparison,
    Conditional,
    HavingClause,
    Parenthetical,
    SubselectComparison,
    WhereClause,
)
from trilogy.core.models.author.expressions import FuncArgs
from trilogy.core.models.author.functions import (
    AggregateGrouping,
    AggregateWrapper,
    CaseElse,
    CaseSimpleWhen,
    CaseWhen,
    FilterItem,
    Function,
    FunctionCallWrapper,
    NavigationWindowItem,
    NumberingWindowItem,
    OrderItem,
    WindowItem,
)
from trilogy.core.models.author.lineage import (
    AlignClause,
    AlignItem,
    DeriveItem,
    MultiSelectLineage,
    RowsetItem,
    SelectLineage,
    SubqueryItem,
    SubselectItem,
    UnionSelectLineage,
)
from trilogy.core.models.author.select_grain import reads_bare_aggregate
from trilogy.core.models.core import (
    ArrayType,
    DataType,
    ListWrapper,
    MapWrapper,
    TraitDataType,
    TupleWrapper,
    ValidatedType,
    arg_to_datatype,
    is_compatible_datatype,
    merge_datatypes,
)
from trilogy.core.models.derivation import (
    calculate_granularity,
    lineage_has_inline_aggregate,
)
from trilogy.core.models.environment.environment import Environment
from trilogy.core.statements.author import SelectStatement
from trilogy.parsing.helpers import Meta
from trilogy.utility import string_to_hash, unique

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
# what the concept builders accept: their fallthrough wraps any constant
ArbitraryInput = FuncArgs | SubselectItem | SubqueryItem

Expr = (
    Function
    | FilterItem
    | WindowItem
    | AggregateWrapper
    | FunctionCallWrapper
    | Parenthetical
    | SubselectItem
    | ConceptRef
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


def process_function_arg(
    arg,
    meta: Meta | None,
    environment: Environment,
):
    # if a function has an anonymous function argument
    # create an implicit concept
    if isinstance(arg, Parenthetical):
        processed = process_function_args([arg.content], meta, environment)
        return Function(
            operator=FunctionType.PARENTHETICAL,
            arguments=processed,
            output_datatype=arg_to_datatype(processed[0]),
            output_purpose=function_args_to_output_purpose(processed, environment),
        )
    elif isinstance(arg, Function):
        # if it's not an aggregate function, we can skip the virtual concepts
        # to simplify anonymous function handling
        if (
            arg.operator not in FunctionClass.AGGREGATE_FUNCTIONS.value
            and arg.operator not in FunctionClass.ONE_TO_MANY.value
        ):
            return arg
        id_hash = string_to_hash(str(arg))
        name = f"{VIRTUAL_CONCEPT_PREFIX}_{arg.operator.value}_{id_hash}"
        if f"{environment.namespace}.{name}" in environment.concepts:
            return environment.concepts[f"{environment.namespace}.{name}"]
        concept = function_to_concept(
            arg,
            name=name,
            environment=environment,
        )
        # to satisfy mypy, concept will always have metadata
        if concept.metadata and meta:
            concept.metadata.line_number = meta.line
        environment.add_concept(concept, meta=meta)
        return concept.reference
    elif isinstance(
        arg,
        (ListWrapper, MapWrapper),
    ):
        id_hash = string_to_hash(str(arg))
        name = f"{VIRTUAL_CONCEPT_PREFIX}_{id_hash}"
        if f"{environment.namespace}.{name}" in environment.concepts:
            return environment.concepts[f"{environment.namespace}.{name}"]
        concept = arbitrary_to_concept(
            arg,
            name=name,
            environment=environment,
        )
        if concept.metadata and meta:
            concept.metadata.line_number = meta.line
        environment.add_concept(concept, meta=meta)
        return concept.reference
    elif isinstance(arg, SubselectItem):
        id_hash = string_to_hash(str(arg))
        name = f"{VIRTUAL_CONCEPT_PREFIX}_subselect_{arg.content.name}_{id_hash}"
        if f"{environment.namespace}.{name}" in environment.concepts:
            return environment.concepts[f"{environment.namespace}.{name}"]
        concept = subselect_to_concept(arg, name, environment.namespace, environment)
        if concept.metadata and meta:
            concept.metadata.line_number = meta.line
        environment.add_concept(concept, meta=meta)
        return concept.reference
    elif isinstance(arg, Concept):
        return arg.reference
    elif isinstance(arg, ConceptRef):
        return environment.concepts[arg.address].reference
    return arg


def process_function_args(
    args,
    meta: Meta | None,
    environment: Environment,
) -> list[ConceptRef | Function | str | int | float | date | datetime]:
    final: list[ConceptRef | Function | str | int | float | date | datetime] = []
    for arg in args:
        final.append(process_function_arg(arg, meta, environment))
    return final


def _value_is_null_literal(value: Any) -> bool:
    return value is None or value is MagicConstants.NULL


# Sentinel: a comparison operand that is not a usable scalar literal.
_NO_LITERAL = object()


def _condition_literal(value: Any) -> Any:
    """The scalar literal carried by a comparison operand, or ``_NO_LITERAL``."""
    while isinstance(value, Parenthetical):
        value = value.content
    if isinstance(value, Function) and value.operator == FunctionType.CONSTANT:
        if len(value.arguments) != 1:
            return _NO_LITERAL
        value = value.arguments[0]
    if isinstance(value, (bool, int, float, str, date, datetime)):
        return value
    return _NO_LITERAL


def _is_nonzero_number(value: Any, environment: Environment) -> bool:
    """A literal divisor, or a constant concept holding one, that `/` and `%`
    cannot be NULL by."""
    while True:
        if (
            isinstance(value, Function)
            and value.operator in (FunctionType.PARENTHETICAL, FunctionType.CONSTANT)
            and len(value.arguments) == 1
        ):
            value = value.arguments[0]
        elif (
            concept := _resolve_concept(value, environment)
        ) is not None and concept.derivation == Derivation.CONSTANT:
            value = concept.lineage
        else:
            break
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        return False
    return value != 0 and math.isfinite(value)


def _resolve_concept(ref: Any, environment: Environment) -> Concept | None:
    if isinstance(ref, ConceptRef):
        resolved: Concept | None = environment.concepts.get(ref.address)
    elif isinstance(ref, Concept):
        resolved = ref
    else:
        return None
    if resolved is None or isinstance(resolved, UndefinedConcept):
        return None
    return resolved


def _case_when_atoms(
    operator: FunctionType, arguments: list[Any], environment: Environment
) -> dict[str, tuple[Any, list[tuple[ComparisonOperator, Any]]]] | None:
    """Per-concept ``(datatype, atoms)`` for a CASE's WHEN tests.

    Returns None when any test isn't a simple ``concept <op> literal`` against a
    *non-nullable* concept — a nullable concept can itself be NULL (a value no
    WHEN represents), so coverage can never be proven in that case.
    """
    pairs: list[tuple[Any, ComparisonOperator, Any]] = []
    if operator == FunctionType.SIMPLE_CASE:
        if not arguments:
            return None
        switch = arguments[0]
        for branch in arguments[1:]:
            if not isinstance(branch, CaseSimpleWhen):
                return None
            pairs.append((switch, ComparisonOperator.EQ, branch.value_expr))
    else:
        for branch in arguments:
            if not isinstance(branch, CaseWhen):
                return None
            cond = branch.comparison
            if not isinstance(cond, Comparison) or isinstance(
                cond, SubselectComparison
            ):
                return None
            left_is_concept = isinstance(cond.left, (Concept, ConceptRef))
            right_is_concept = isinstance(cond.right, (Concept, ConceptRef))
            if left_is_concept and not right_is_concept:
                pairs.append((cond.left, cond.operator, cond.right))
            elif right_is_concept and not left_is_concept:
                pairs.append((cond.right, cond.operator, cond.left))
            else:
                return None

    grouped: dict[str, tuple[Any, list[tuple[ComparisonOperator, Any]]]] = {}
    for ref, op, raw in pairs:
        concept = _resolve_concept(ref, environment)
        if concept is None or Modifier.NULLABLE in concept.modifiers:
            return None
        value = _condition_literal(raw)
        if value is _NO_LITERAL:
            return None
        grouped.setdefault(concept.address, (concept.datatype, []))[1].append(
            (op, value)
        )
    return grouped


def _case_is_exhaustive(
    operator: FunctionType, arguments: list[Any], environment: Environment
) -> bool:
    """True when a CASE's WHEN conditions provably cover the whole input
    domain, so no row falls through to the (absent) ELSE.

    Reuses the domain-coverage proof from datasource injection
    (``conditions_cover_domain``)."""
    from trilogy.core.models.build.condition_domains import conditions_cover_domain

    atoms = _case_when_atoms(operator, arguments, environment)
    return atoms is not None and conditions_cover_domain(atoms)


def _function_is_nullable(fn: Function, environment: Environment) -> bool:
    op = fn.operator
    arguments = list(fn.arguments)
    if op in (FunctionType.CASE, FunctionType.SIMPLE_CASE):
        branches = [
            a for a in arguments if isinstance(a, (CaseWhen, CaseSimpleWhen, CaseElse))
        ]
        # A nullable branch *value* makes the whole expression nullable.
        if any(_expr_is_nullable(b.expr, environment) for b in branches):
            return True
        if any(isinstance(a, CaseElse) for a in branches):
            return False
        # No ELSE: unmatched rows fall through to NULL — unless the WHEN
        # conditions provably cover the domain (then no row is unmatched).
        return not _case_is_exhaustive(op, arguments, environment)
    if op == FunctionType.COALESCE:
        # NULL only when every fallback is itself nullable.
        return all(_expr_is_nullable(a, environment) for a in arguments)
    if op == FunctionType.NULLIF:
        # nullif(a, b) is NULL whenever a == b.
        return True
    if op in (FunctionType.CONSTANT, FunctionType.TYPED_CONSTANT):
        return any(_value_is_null_literal(a) for a in arguments)
    if op in NEVER_NULL_FUNCTIONS:
        return False
    if op in ZERO_DIVISOR_FUNCTIONS and all(
        _is_nonzero_number(a, environment) for a in arguments[1:]
    ):
        return _expr_is_nullable(arguments[0], environment)
    if op in NULL_INTRODUCING_FUNCTIONS:
        return True
    if op == FunctionType.CAST and cast_introduces_null(arguments):
        return True
    if op in (FunctionType.GROUP, FunctionType.RECURSE_EDGE):
        # group(expr, *grain): nullability tracks the wrapped expression; a
        # walk ends on a row whose edge is NULL and takes that row's start.
        return bool(arguments) and _expr_is_nullable(arguments[0], environment)
    # Scalar functions and remaining aggregates propagate NULL from any input.
    return any(_expr_is_nullable(a, environment) for a in arguments)


def _expr_is_nullable(expr: Any, environment: Environment) -> bool:
    """True when ``expr`` can evaluate to NULL.

    Walks an authored expression tree. Concept leaves stop the recursion —
    a referenced concept's own ``modifiers`` already encode (transitively)
    whether it is nullable, so we never descend into its lineage.
    """
    if _value_is_null_literal(expr):
        return True
    if isinstance(
        expr,
        (int, float, str, bool, date, datetime, ListWrapper, TupleWrapper, MapWrapper),
    ):
        return False
    if isinstance(expr, (ConceptRef, Concept)):
        concept: Concept | None
        if isinstance(expr, ConceptRef):
            concept = environment.concepts.get(expr.address)
        else:
            concept = expr
        if concept is None or isinstance(concept, UndefinedConcept):
            return False
        return Modifier.NULLABLE in concept.modifiers
    if isinstance(expr, Parenthetical):
        return _expr_is_nullable(expr.content, environment)
    if isinstance(expr, FunctionCallWrapper):
        return _expr_is_nullable(expr.content, environment)
    if isinstance(expr, AggregateWrapper):
        return _expr_is_nullable(expr.function, environment)
    if isinstance(expr, FilterItem):
        # A filtered value is a partial property of its base: consumed at any
        # grain wider than the filter (co-projection with the base key, an
        # aggregate over the full group), it null-extends where the condition
        # fails — nullable even when its source is not.
        return True
    if isinstance(expr, NumberingWindowItem):
        # row_number / rank / dense_rank always produce a value.
        return False
    if isinstance(expr, NavigationWindowItem):
        if expr.type in (WindowType.COUNT, WindowType.COUNT_DISTINCT):
            return False
        # lag / lead yield NULL past the partition edge.
        if expr.type in (WindowType.LAG, WindowType.LEAD):
            return True
        # sum / min / max / avg over a window follow their input.
        return _expr_is_nullable(expr.content, environment)
    if isinstance(expr, (CaseWhen, CaseSimpleWhen, CaseElse)):
        return _expr_is_nullable(expr.expr, environment)
    if isinstance(expr, Conditional):
        return _expr_is_nullable(expr.left, environment) or _expr_is_nullable(
            expr.right, environment
        )
    if isinstance(expr, Comparison):
        # IS [NOT] NULL always yields a non-null boolean.
        if expr.operator in (ComparisonOperator.IS, ComparisonOperator.IS_NOT):
            return False
        return _expr_is_nullable(expr.left, environment) or _expr_is_nullable(
            expr.right, environment
        )
    if isinstance(expr, Function):
        return _function_is_nullable(expr, environment)
    # Catch-all: any other concept-bearing node (Between, SubselectItem, ...)
    # is nullable if any concept it references is.
    if isinstance(expr, ConceptArgs):
        return any(
            _expr_is_nullable(arg, environment) for arg in expr.concept_arguments
        )
    return False


def is_nullable_lineage(lineage: Any, environment: Environment) -> bool:
    """Whether a derived concept with this lineage can produce NULL values."""
    return _expr_is_nullable(lineage, environment)


def get_lineage_modifiers(lineage: Any, environment: Environment) -> list[Modifier]:
    """Modifiers a derived concept inherits from its ``lineage``.

    Currently only nullability: a derivation is nullable when its expression
    can yield NULL — a CASE with no ELSE, ``nullif``, an arithmetic op over a
    nullable input, etc. See ``is_nullable_lineage``.
    """
    if is_nullable_lineage(lineage, environment):
        return [Modifier.NULLABLE]
    return []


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


def row_tuple_function(elements: list[Any]) -> Function:
    """Wrap an ordered tuple of column expressions as a ROW_TUPLE function so its
    components surface as concept arguments (for sourcing) and the operand renders
    as a composite row constructor."""
    merged = merge_datatypes([arg_to_datatype(e) for e in elements])
    return Function(
        operator=FunctionType.ROW_TUPLE,
        output_datatype=ArrayType(type=merged),
        output_purpose=Purpose.PROPERTY,
        arguments=list(elements),
        arg_count=InfiniteFunctionArgs,
    )


def rewrite_composite_membership(left: Any, right: Any, operator: ComparisonOperator):
    """When both sides of an `in`/`not in` are tuples, rewrite them into ROW_TUPLE
    functions for row-wise (composite) membership. Leaves scalar-vs-tuple value-list
    membership and all non-membership comparisons untouched."""
    if operator not in (ComparisonOperator.IN, ComparisonOperator.NOT_IN):
        return left, right
    left_tuple = isinstance(left, TupleWrapper)
    right_tuple = isinstance(right, TupleWrapper)
    # `x in (a, b, c)` (scalar left) stays an ordinary value-list membership
    if not left_tuple:
        return left, right
    if not right_tuple:
        raise InvalidSyntaxException(
            f"A column tuple {tuple(str(v) for v in left.val)} can only be tested for "
            f"membership against a tuple of the same arity, e.g. `(a, b) in (set.a, "
            f"set.b)`."
        )
    if len(left.val) != len(right.val):
        raise InvalidSyntaxException(
            "Composite membership requires both tuples to have the same number of "
            f"elements; got {len(left.val)} and {len(right.val)}."
        )
    return row_tuple_function(list(left.val)), row_tuple_function(list(right.val))


def resolve_subquery_membership(left: Any, right: Any) -> tuple[Any, Any]:
    """Reconcile a `(select ...)` subquery RHS with the membership left side.

    A single-output subquery is a scalar membership set (`x in (select rs.x)`).
    A multi-output subquery is a row-tuple set, admissible only against a left
    tuple of the same arity — the left is lowered to ROW_TUPLE so membership
    stays row-wise, the same build shape as authored `(a, b) in (rs.a, rs.b)`."""
    right_arity = len(right.contents)
    if isinstance(left, TupleWrapper):
        left_arity = len(left.val)
        if left_arity != right_arity:
            raise InvalidSyntaxException(
                f"Tuple membership arity mismatch: left side has {left_arity} "
                f"field{'s' if left_arity != 1 else ''} but the subquery selects "
                f"{right_arity} field{'s' if right_arity != 1 else ''}."
            )
        return row_tuple_function(list(left.val)), right
    if right_arity != 1:
        raise InvalidSyntaxException(
            "a scalar value cannot be tested for membership against a "
            f"`(select ...)` subquery that projects {right_arity} columns; wrap "
            f"the left side in a {right_arity}-field tuple, or project a single "
            "column from the subquery."
        )
    return left, right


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
    the rest of it determines through datasource bindings."""
    if len(grain.components) < 2:
        return grain
    kept = minimize_by_bindings(grain.component_order, environment)
    return Grain(
        components=set(kept), component_order=kept, where_clause=grain.where_clause
    )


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


def function_to_concept(
    parent: Function,
    name: str,
    environment: Environment,
    namespace: str | None = None,
    metadata: Metadata | None = None,
) -> Concept:

    pkeys: list[Concept] = []
    namespace = namespace or environment.namespace
    if parent.operator == FunctionType.ALIAS:
        source = parent.arguments[0]
        if isinstance(source, ConceptRef) and _alias_target_cycles(
            f"{namespace}.{name}", source, environment
        ):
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
    concrete_args, row_parents, is_metric = _row_parents(parent, environment)
    pkeys += row_parents
    grain: Grain | None = Grain()
    for x in pkeys:
        grain += x.grain
    if grain is not None:
        grain = _bindings_minimal(grain, environment)
    if parent.operator in FunctionClass.ONE_TO_MANY.value:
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
    keys = Grain.from_concepts(set(key_grain), environment).components
    if parent.operator in FunctionClass.ONE_TO_MANY.value:
        keys = keys | {unnest_ordinal(name, namespace, environment).address}
    # A metric's grain is the grouping grain it's aggregated to (its keys),
    # not the union of those keys' own grains — summing x.grain descends a
    # property grouping key like week_seq down to its key (date.id), finer
    # than the metric actually lives at. keys already holds the grouping
    # addresses.
    if is_metric and grain is not None:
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
    if parent.operator in FunctionClass.AGGREGATE_FUNCTIONS.value:
        derivation = Derivation.AGGREGATE
        if (
            grain
            and grain.components
            and all(x == ALL_ROWS_ADDRESS for x in grain.components)
        ):
            granularity = Granularity.SINGLE_ROW
        else:
            granularity = Granularity.MULTI_ROW
    elif parent.operator == FunctionType.UNION:
        derivation = Derivation.UNION
        granularity = Granularity.MULTI_ROW
    elif parent.operator in FunctionClass.ONE_TO_MANY.value:
        derivation = Derivation.UNNEST
        granularity = Granularity.MULTI_ROW
    elif parent.operator == FunctionType.RECURSE_EDGE:
        derivation = Derivation.RECURSIVE
        granularity = Granularity.MULTI_ROW
    elif (
        parent.operator in FunctionClass.SINGLE_ROW.value
        or concrete_args
        and all(x.derivation == Derivation.CONSTANT for x in concrete_args)
    ):
        derivation = Derivation.CONSTANT
        granularity = Granularity.SINGLE_ROW
    else:
        derivation = Derivation.BASIC
        # single-row inputs (e.g. grainless aggregates) combine to a single row;
        # a grand-total (abstract) grain reached BY AGGREGATION is single-row even
        # when the flattened concrete args look multi-row (e.g. sum(x)/greatest(
        # sum(1),1) whose args flatten to the raw columns). Gate on an inline
        # aggregate so an abstract grain from a multi-row UNION/bag passthrough
        # stays multi-row. Mirrors calculate_granularity.
        if (
            grain is not None
            and grain.abstract
            and lineage_has_inline_aggregate(parent)
        ) or (
            concrete_args
            and all(x.granularity == Granularity.SINGLE_ROW for x in concrete_args)
        ):
            granularity = Granularity.SINGLE_ROW
        else:
            granularity = Granularity.MULTI_ROW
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
            derivation=derivation,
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
        derivation=derivation,
        granularity=granularity,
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


def _window_over_refs(over: list) -> list[ConceptRef | Concept]:
    """Flatten a window's `over` list to concept references for grain
    purposes. Expression items (e.g. `partition by upper(country)`) are
    replaced with their dependent concept refs since they carry no address
    until they're materialized at build time."""
    refs: list[ConceptRef | Concept] = []
    for item in over:
        if isinstance(item, (ConceptRef, Concept)):
            refs.append(item)
        else:
            refs.extend(get_concept_arguments(item))
    return refs


_WINDOW_ITEM_TYPES = (NumberingWindowItem, NavigationWindowItem, WindowItem)


def _subexpressions(node: Any) -> list[Any]:
    """The expressions a window may hide under in a wrapping lineage."""
    if isinstance(
        node,
        (
            Parenthetical,
            FunctionCallWrapper,
            NavigationWindowItem,
            FilterItem,
            SubselectItem,
            SubqueryItem,
            RowsetItem,
        ),
    ):
        return [node.content]
    if isinstance(node, (Function, NumberingWindowItem)):
        return [node.arguments]
    if isinstance(node, Between):
        return [node.left, node.low, node.high]
    if isinstance(node, (Conditional, Comparison)):
        return [node.left, node.right]
    if isinstance(node, CaseWhen):
        return [node.comparison, node.expr]
    if isinstance(node, (OrderItem, CaseSimpleWhen, CaseElse, DeriveItem)):
        return [node.expr]
    if isinstance(node, AggregateWrapper):
        return [node.function, node.by]
    return [node.by] if isinstance(node, AggregateGrouping) else []


def _orderings(node: Any) -> list[Any]:
    """A window's partition and order, a select's order."""
    if isinstance(node, _WINDOW_ITEM_TYPES):
        return [node.over, node.order_by]
    if isinstance(node, (SubselectItem, SelectLineage, MultiSelectLineage)):
        return [node.order_by]
    return []


def _walk_nested_windows(node: Any, found: list, seen: set[int]) -> None:
    if node is None or isinstance(node, (str, int, float, bool, ConceptRef)):
        return
    if id(node) in seen:
        return
    seen.add(id(node))
    if isinstance(node, _WINDOW_ITEM_TYPES):
        found.append(node)
        return
    for child in _subexpressions(node):
        if isinstance(child, (list, tuple)):
            for item in child:
                _walk_nested_windows(item, found, seen)
        elif child is not None:
            _walk_nested_windows(child, found, seen)


def _gather_nested_windows(lineage: Any) -> list:
    """Every window item nested anywhere inside `lineage` (e.g. under a CASE,
    arithmetic, or comparison wrapper). Descent stops at each window — a window's
    own `over`/`order_by` are deliberately not searched, since those carry the
    aggregate we must *not* surface as a grain key."""
    found: list = []
    _walk_nested_windows(lineage, found, set())
    return found


def _nested_window_grain_refs(lineage: Any) -> list[ConceptRef | Concept]:
    """Partition/anchor keys of windows nested in a non-window lineage."""
    refs: list[ConceptRef | Concept] = []
    for window in _gather_nested_windows(lineage):
        refs.extend(_window_over_refs(list(window.over or [])))
        if isinstance(window, NumberingWindowItem):
            refs.extend(window.arguments or [])
    return refs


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


def _order_value_keys(
    ref: ConceptRef, environment: Environment, seen: frozenset[str] = frozenset()
) -> list:
    """What a window ordered by `ref` is a function of: an aggregate `by`
    fixed keys gives those keys, named or inline (`sum(y) by g, p` is a value
    per `(g, p)`), and a scalar of one gives its inputs' keys."""
    concept = environment.concepts.get(ref.address)
    if concept is None or ref.address in seen or concept.lineage is None:
        return [ref]
    lineage = concept.lineage
    if isinstance(lineage, AggregateWrapper):
        return list(lineage.by) if lineage.by else [ref]
    if concept.derivation != Derivation.BASIC:
        return [ref]
    relevant, _ = get_relevant_parent_concepts(lineage)
    keys = [
        k
        for r in relevant
        for k in _order_value_keys(r, environment, seen | {ref.address})
    ]
    reads_by = any(k.address not in {r.address for r in relevant} for k in keys)
    return keys if reads_by else [ref]


def _window_order_refs(parent: WindowItem, environment: Environment) -> list:
    refs: list = []
    for item in parent.order_by or []:
        relevant, _ = get_relevant_parent_concepts(item.expr)
        refs += [k for r in relevant for k in _order_value_keys(r, environment)]
    return refs


def _numbering_window_to_concept(
    parent: NumberingWindowItem,
    name: str,
    namespace: str,
    environment: Environment,
    metadata: Metadata,
) -> Concept:
    anchor: Concept | None = None
    if parent.arguments:
        anchor = environment.concepts[parent.arguments[0].address]
        if isinstance(anchor, UndefinedConcept):
            return UndefinedConcept(address=f"{namespace}.{name}", metadata=metadata)
    arg_addresses = [a.address for a in parent.arguments]
    over_refs = _window_over_refs(list(parent.over))
    order_refs = _window_order_refs(parent, environment)
    # the rank of a tuple of its arguments, partition and order columns
    # (`Windows.group_by_tuple_splits_value`)
    frame_addresses = [y.address for y in over_refs + order_refs]
    if arg_addresses:
        keys = (
            Grain.from_concepts(arg_addresses + frame_addresses, environment).components
            or set()
        )
        keys = set(keys) | set(arg_addresses)
    else:
        keys = {f"{namespace}.{name}"}

    grain_components: list = list(over_refs) + list(parent.arguments) + order_refs
    final_grain = (
        Grain.from_concepts(grain_components, environment) if arg_addresses else Grain()
    )

    modifiers = get_lineage_modifiers(parent, environment)
    if parent.type in (WindowType.RANK, WindowType.DENSE_RANK):
        datatype: TraitDataType | DataType = TraitDataType(
            type=DataType.INTEGER, traits=["rank"]
        )
    else:
        datatype = DataType.INTEGER
    return Concept(
        name=name,
        datatype=datatype,
        purpose=Purpose.PROPERTY,
        lineage=parent,
        metadata=metadata,
        grain=final_grain,
        namespace=namespace,
        keys=keys,
        modifiers=modifiers,
        derivation=Derivation.WINDOW,
        granularity=anchor.granularity if anchor else Granularity.MULTI_ROW,
    )


def _carried_by_stream(ref: Any, stream: set[str], environment: Environment) -> bool:
    """Whether a frame ref is a value of the stream's rows: one of its keys,
    at or above its grain, or a scalar derivation of such values."""
    if ref.address in stream:
        return True
    concept = environment.concepts[ref.address]
    if concept.grain and set(concept.grain.components) <= stream:
        return True
    if concept.derivation == Derivation.BASIC and concept.lineage:
        return all(
            _carried_by_stream(arg, stream, environment)
            for arg in concept.lineage.concept_arguments
        )
    return False


def _frame_ref_grain(ref: Any, environment: Environment) -> set[str]:
    concept = environment.concepts[ref.address]
    if concept.grain and concept.grain.components:
        return set(concept.grain.components)
    return {concept.address}


def _navigation_window_to_concept(
    parent: NavigationWindowItem,
    name: str,
    namespace: str,
    environment: Environment,
    metadata: Metadata,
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
        bcontent = arbitrary_to_concept(
            parent.content, environment, namespace=namespace
        )
    elif isinstance(parent.content, ConceptRef):
        bcontent = environment.concepts[parent.content.address]
    else:
        raise NotImplementedError(
            f"Navigation window function with content type {type(parent.content)} not yet supported"
        )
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
    for ref in list(over_refs) + order_refs:
        if not _carried_by_stream(ref, stream, environment):
            grain_components += sorted(_frame_ref_grain(ref, environment))
    final_grain = Grain.from_concepts(grain_components, environment)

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


def align_item_to_concept(
    parent: AlignItem,
    align_clause: AlignClause,
    selects: list[SelectStatement],
    environment: Environment,
    where: WhereClause | None = None,
    having: HavingClause | None = None,
    limit: int | None = None,
) -> Concept:
    align = parent
    # Align tolerates any datatypes the engine can coerce together: traits are
    # pure annotations (``numeric(15,2)::usd`` aligns with bare ``numeric(15,2)``)
    # and the whole integer/bigint/float/numeric family is mutually compatible
    # (so ``date_dim.moy`` bigint aligns with ``month(date)`` int::month). Use the
    # structural compatibility check rather than exact-inner-type grouping.
    raw_datatypes = [c.datatype for c in align.concepts]
    if any(
        not is_compatible_datatype(a, b)
        for i, a in enumerate(raw_datatypes)
        for b in raw_datatypes[i + 1 :]
    ):
        raise InvalidSyntaxException(
            f"Datatypes do not align for merged statements {align.alias}, have {set(raw_datatypes)}"
        )
    # Prefer a trait-bearing representative so the merged concept keeps the richer
    # type information; otherwise widen across the compatible set.
    merged_datatype = next(
        (dt for dt in raw_datatypes if isinstance(dt, TraitDataType)),
        merge_datatypes(raw_datatypes),
    )

    new_selects = [x.as_lineage(environment) for x in selects]
    multi_lineage = MultiSelectLineage(
        selects=new_selects,
        align=align_clause,
        namespace=align.namespace,
        where_clause=where,
        having_clause=having,
        limit=limit,
        hidden_components={y for x in new_selects for y in x.hidden_components},
    )
    grain = Grain()
    new = Concept(
        name=align.alias,
        datatype=merged_datatype,
        purpose=Purpose.PROPERTY,
        lineage=multi_lineage,
        grain=grain,
        namespace=align.namespace,
        granularity=Granularity.MULTI_ROW,
        derivation=Derivation.MULTISELECT,
        keys={x.address for x in align.concepts},
    )
    return new


def union_item_to_concept(
    parent: AlignItem,
    align_clause: AlignClause,
    selects: list[SelectStatement],
    environment: Environment,
    purpose: Purpose | None = None,
    datatype: DataType | TraitDataType | ValidatedType | None = None,
    nullable: bool = False,
    keys: set[str] | None = None,
    lineage: UnionSelectLineage | None = None,
) -> Concept:
    """Build one positional output concept of a relational ``union(...)`` TVF.

    Mirrors :func:`align_item_to_concept` (the arm/positional binding shape is
    shared) but the concept's lineage is a ``UnionSelectLineage`` and its
    derivation is ``TVF_UNION`` so it lowers to a column-stack UNION rather than
    a FULL-JOIN merge. ``purpose``/``datatype`` override the inferred values
    when the output signature is explicit; ``nullable`` only ever forces
    nullability ON, since a stacked column carries NULL wherever any arm does.
    """
    align = parent
    raw_datatypes = [c.datatype for c in align.concepts]
    if any(
        not is_compatible_datatype(a, b)
        for i, a in enumerate(raw_datatypes)
        for b in raw_datatypes[i + 1 :]
    ):
        raise InvalidSyntaxException(
            f"Datatypes do not align for union output {align.alias}, "
            f"have {set(raw_datatypes)}"
        )
    inferred = next(
        (dt for dt in raw_datatypes if isinstance(dt, TraitDataType)),
        merge_datatypes(raw_datatypes),
    )
    if datatype is not None and not all(
        is_compatible_datatype(datatype, dt) for dt in raw_datatypes
    ):
        raise InvalidSyntaxException(
            f"Output column '{align.alias}' declared as {datatype} but arms "
            f"produce incompatible types {set(raw_datatypes)}"
        )
    merged_datatype = datatype if datatype is not None else inferred

    # A KEY output is its own grain component; a PROPERTY is keyed on `keys`,
    # the set op's grain (its arms' grain positions, plus a UNION ALL's arm
    # key). Never a metric: a metric output would be dropped from downstream
    # grain and break consumers that re-aggregate the stacked result.
    if lineage is None:
        new_selects = [x.as_lineage(environment) for x in selects]
        lineage = UnionSelectLineage(
            selects=new_selects,
            align=align_clause,
            namespace=align.namespace,
            hidden_components={y for x in new_selects for y in x.hidden_components},
        )
    union_lineage = lineage
    purpose = purpose or Purpose.KEY
    new = Concept(
        name=align.alias,
        datatype=merged_datatype,
        purpose=purpose,
        lineage=union_lineage,
        grain=(
            Grain(components={f"{align.namespace}.{align.alias}"})
            if purpose == Purpose.KEY
            else Grain(components=keys or set())
        ),
        namespace=align.namespace,
        granularity=Granularity.MULTI_ROW,
        derivation=Derivation.TVF_UNION,
        keys=keys if purpose != Purpose.KEY else None,
        # A stacked column is nullable wherever ANY arm's is: the arms are
        # rows of one column, not sides of a join. Read as non-nullable,
        # sibling aggregates over it rejoin on their shared group keys with
        # plain `=` and silently drop the NULL group, which GROUP BY treats as
        # a value.
        modifiers=(
            [Modifier.NULLABLE]
            if nullable
            or any(_expr_is_nullable(c, environment) for c in align.concepts)
            else []
        ),
    )
    return new


def derive_item_to_concept(
    parent: ArbitraryInput,
    name: str,
    lineage: MultiSelectLineage,
    namespace: str | None = None,
) -> Concept:
    datatype = arg_to_datatype(parent)
    grain = Grain()
    new = Concept(
        name=name,
        datatype=datatype,
        purpose=Purpose.PROPERTY,
        lineage=lineage,
        grain=grain,
        namespace=namespace or DEFAULT_NAMESPACE,
        granularity=Granularity.MULTI_ROW,
        derivation=Derivation.MULTISELECT,
        # A derive output is computed at the merge grain, so its keys are the
        # aligned concepts. Without this it has no keys and gets treated as a
        # grain component itself, forcing a spurious top-level GROUP BY over the
        # derived metric columns.
        keys={item.aligned_concept for item in lineage.align.items},
    )
    return new


def generate_concept_name(
    parent: ArbitraryInput,
) -> str:
    """Generate a name for a concept based on its parent type and content."""
    if isinstance(parent, AggregateWrapper):
        return f"{VIRTUAL_CONCEPT_PREFIX}_agg_{parent.function.operator.value}_{string_to_hash(str(parent))}"
    elif isinstance(parent, WindowItem):
        return f"{VIRTUAL_CONCEPT_PREFIX}_window_{parent.type.value}_{string_to_hash(str(parent))}"
    elif isinstance(parent, FilterItem):
        if isinstance(parent.content, ConceptRef):
            return f"{VIRTUAL_CONCEPT_PREFIX}_filter_{parent.content.name}_{string_to_hash(str(parent))}"
        else:
            return f"{VIRTUAL_CONCEPT_PREFIX}_filter_{string_to_hash(str(parent))}"
    elif isinstance(parent, Function):
        if parent.operator == FunctionType.GROUP:
            return f"{VIRTUAL_CONCEPT_PREFIX}_group_to_{string_to_hash(str(parent))}"
        else:
            return f"{VIRTUAL_CONCEPT_PREFIX}_func_{parent.operator.value}_{string_to_hash(str(parent))}"
    elif isinstance(parent, Parenthetical):
        return f"{VIRTUAL_CONCEPT_PREFIX}_paren_{string_to_hash(str(parent))}"
    elif isinstance(parent, FunctionCallWrapper):
        return f"{VIRTUAL_CONCEPT_PREFIX}_{parent.name}_{string_to_hash(str(parent))}"
    elif isinstance(parent, SubselectItem):
        return f"{VIRTUAL_CONCEPT_PREFIX}_subselect_{parent.content.name}_{string_to_hash(str(parent))}"
    elif isinstance(parent, Comparison):
        return f"{VIRTUAL_CONCEPT_PREFIX}_comp_{string_to_hash(str(parent))}"
    else:  # ListWrapper, MapWrapper, or primitive types
        return f"{VIRTUAL_CONCEPT_PREFIX}_{string_to_hash(str(parent))}"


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
                Granularity.MULTI_ROW if concrete_args else Granularity.SINGLE_ROW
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


def arbitrary_to_concept(
    parent: ArbitraryInput,
    environment: Environment,
    namespace: str | None = None,
    name: str | None = None,
    metadata: Metadata | None = None,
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


# (ComparisonOperator defines __eq__ without __hash__, so pairs, not a dict.)
_EXACT_LIKE = (
    (ComparisonOperator.LIKE, ComparisonOperator.EQ),
    (ComparisonOperator.NOT_LIKE, ComparisonOperator.NE),
)


def like_or_equality(left: Any, right: Any, operator: ComparisonOperator) -> Comparison:
    """A `like` whose literal pattern has no wildcard is that string's
    equality; stated as one, it reaches what reads equalities (a partition's
    `complete where`, value pins). A `like '%'` keeps every non-NULL string,
    so it is `is not null`, which the NOT NULL strip can drop."""
    if (
        operator in (ComparisonOperator.LIKE, ComparisonOperator.ILIKE)
        and isinstance(right, str)
        and matches_any(right)
    ):
        return Comparison(
            left=left, right=MagicConstants.NULL, operator=ComparisonOperator.IS_NOT
        )
    exact = next((eq for like, eq in _EXACT_LIKE if like == operator), None)
    if exact is not None and isinstance(right, str):
        value = literal_value(right)
        if value is not None:
            return Comparison(left=left, right=value, operator=exact)
    return Comparison(left=left, right=right, operator=operator)
