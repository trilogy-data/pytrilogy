"""Creating a function from its arguments: the checks they pass, the type
and purpose the call returns, and a concept derived from one."""

from collections.abc import Callable
from datetime import date, datetime
from typing import TYPE_CHECKING, Any

from trilogy.constants import MagicConstants
from trilogy.core.casts import READ_FUNCTION_TARGETS, text_to_instant
from trilogy.core.enums import (
    ComparisonOperator,
    DatePart,
    FunctionClass,
    FunctionType,
    Granularity,
    Purpose,
)
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.functions.output_types import _is_literal_constant
from trilogy.core.functions.registry import (
    FUNCTION_REGISTRY,
    VALID_INPUTS_TYPE,
    FunctionConfig,
)
from trilogy.core.models.author.concept import Concept, ConceptRef, UndefinedConcept
from trilogy.core.models.author.conditions import (
    BareCondition,
    Between,
    Comparison,
    Conditional,
    Parenthetical,
    WhereClause,
)
from trilogy.core.models.author.custom import CustomType
from trilogy.core.models.author.functions import (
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
)
from trilogy.core.models.author.lineage import RowsetItem, SubselectItem
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    DataType,
    EnumType,
    NumericType,
    TraitDataType,
    ValidatedType,
    arg_to_datatype,
    base_type,
    merge_datatypes,
)
from trilogy.core.models.environment.concepts import EnvironmentConceptDict
from trilogy.core.models.environment.environment import Environment

if TYPE_CHECKING:
    from trilogy.parsing.helpers import Meta

GENERIC_ARGS = Concept | ConceptRef | Function | str | int | float | date | datetime


# Functions whose result can leave the input's declared value domain: the sum
# of bigint[0..716] values is not bounded by 716, nor is score * 2. Order
# statistics and selection functions (min/max/any/coalesce/case) return values
# drawn from the input domain, so they keep it.
DOMAIN_DROPPING_FUNCTIONS = {
    FunctionType.SUM,
    FunctionType.ADD,
    FunctionType.SUBTRACT,
    FunctionType.MULTIPLY,
    FunctionType.DIVIDE,
    FunctionType.POWER,
    FunctionType.ABS,
}


def strip_value_domain(datatype: CONCRETE_TYPES) -> CONCRETE_TYPES:
    """Drop declared value-domain restrictions (ValidatedType ranges/pattern,
    EnumType membership) while keeping the base type and trait annotations."""
    if isinstance(datatype, TraitDataType):
        stripped = strip_value_domain(datatype.type)
        if stripped is not datatype.type:
            return TraitDataType(type=stripped, traits=datatype.traits)
        return datatype
    if isinstance(datatype, (ValidatedType, EnumType)):
        return datatype.type
    return datatype


def refine_output_type(
    operator: FunctionType,
    output_type: CONCRETE_TYPES,
    type_lookup: Callable[[str], CustomType | None] | None,
) -> CONCRETE_TYPES:
    """Single seam for which type refinements survive applying a function:
    declared value domains are a system rule (dropped when the output can
    leave the input domain), trait annotations an author rule (dropped when
    the trait's type declaration lists the operator in its DROP clause)."""
    if operator in DOMAIN_DROPPING_FUNCTIONS:
        output_type = strip_value_domain(output_type)
    if isinstance(output_type, TraitDataType) and type_lookup is not None:
        kept = []
        for trait in output_type.traits:
            declared = type_lookup(trait)
            if declared is not None and operator in declared.drop_on:
                continue
            kept.append(trait)
        if kept != output_type.traits:
            output_type = TraitDataType(type=output_type.type, traits=kept)
    return output_type


class FunctionFactory:
    def __init__(
        self,
        environment: Environment | None = None,
        type_lookup: Callable[[str], CustomType | None] | None = None,
    ):
        # type_lookup lets parse-time callers resolve custom types staged in
        # the current document but not yet committed to environment.data_types.
        self.environment = environment
        self.type_lookup = type_lookup

    def _resolve_type(self, name: str) -> CustomType | None:
        if self.type_lookup is not None:
            return self.type_lookup(name)
        if self.environment is not None:
            return self.environment.data_types.get(name)
        return None

    def _read_text(self, value: Any, target: DataType, meta: "Meta | None"):
        """A string read as a date or an instant, as a cast reads it; a
        literal is folded, and one with no reading is refused."""
        if not isinstance(value, str):
            return self.create_function([value, target], FunctionType.CAST, meta)
        read = text_to_instant(value, target)
        if read is None:
            raise InvalidSyntaxException(f"Cannot cast {value!r} to {target}")
        return self.create_function([read], FunctionType.CONSTANT, meta)

    def create_function(
        self,
        args: list[Any],
        operator: FunctionType,
        meta: "Meta | None" = None,
    ):
        if operator not in FUNCTION_REGISTRY:
            raise ValueError(f"Function {operator} not in registry")
        config = FUNCTION_REGISTRY[operator]
        valid_inputs: VALID_INPUTS_TYPE = config.valid_inputs or set(DataType)
        output_purpose = config.output_purpose
        arg_count = config.arg_count

        if args:
            if not self.environment:
                raise ValueError("Environment required for function creation with args")
            # TODO: remove this dependency
            from trilogy.core.construction.arguments import process_function_args

            full_args = process_function_args(
                args, environment=self.environment, meta=meta
            )
        else:
            full_args = []
        read = _read_function_target(operator, full_args)
        if read is not None:
            return self._read_text(full_args[0], read, meta)
        if (
            operator == FunctionType.COUNT
            and full_args
            and self.environment is not None
            and _is_constant_count_argument(full_args[0], self.environment)
        ):
            raise InvalidSyntaxException(
                "count(<constant>) does not identify rows. Count the row grain "
                "instead, for example `count(grain(key1, key2))`; for a "
                "conditional count use `count(grain(key1, key2) ? condition)`."
            )
        final_output_type = self._derive_output_type(operator, full_args, config)
        if final_output_type is None:
            return Function(
                operator=operator,
                arguments=full_args,  # type: ignore
                output_datatype=DataType.UNKNOWN,
                output_purpose=output_purpose or Purpose.PROPERTY,
                valid_inputs=valid_inputs,
                arg_count=arg_count,
            )

        if not output_purpose:
            if operator in FunctionClass.AGGREGATE_FUNCTIONS.value:
                output_purpose = Purpose.METRIC
            else:
                output_purpose = Purpose.PROPERTY

        func = Function(
            operator=operator,
            arguments=full_args,  # type: ignore
            output_datatype=final_output_type,
            output_purpose=output_purpose,
            valid_inputs=valid_inputs,
            arg_count=arg_count,
        )
        func.validate_arguments()
        return func

    def bare_condition(self, operand: Any) -> BareCondition:
        """`operand` as a condition (see `BareCondition`)."""
        datatype = arg_to_datatype(operand)
        if datatype == DataType.BOOL:
            return BareCondition(
                left=operand, right=True, operator=ComparisonOperator.EQ
            )
        if datatype == DataType.INTEGER:
            return BareCondition(
                left=self.create_function([operand], FunctionType.BOOL),
                right=True,
                operator=ComparisonOperator.EQ,
            )
        return BareCondition(
            left=operand, right=MagicConstants.NULL, operator=ComparisonOperator.IS_NOT
        )

    def _retype_bare_condition(self, node: BareCondition) -> None:
        """Re-spell a bare condition now that its operand is typed. A
        parameter was UNKNOWN at declaration and spelled `is not null`; bound
        to a boolean it is `= true`. The integer spelling wraps the operand in
        `bool()`, which types as BOOL and so is kept."""
        self.retype_expression(node.left)
        spelled = self.bare_condition(node.left)
        node.left, node.right, node.operator = (
            spelled.left,
            spelled.right,
            spelled.operator,
        )

    def retype_expression(self, node: Any) -> None:
        """Re-derive types bottom-up over an expanded `def` body.

        A custom function's body is typed once, at declaration, when every
        parameter is still an unbound reference of UNKNOWN type - so
        `output_type_function` and `valid_inputs` both pass vacuously and the
        body's real types only surface in the warehouse. Expansion substitutes
        arguments structurally without retyping, so this pass runs afterwards,
        over the bound tree, to recover the checks an inline expression gets.

        The walk is generic over every composite expression node, but only
        Function is re-derived: it is the sole node that STORES a type. Every
        other node exposes `output_datatype` as a property delegating to its
        children (`AggregateWrapper` -> its function, `Parenthetical` ->
        `arg_to_datatype(content)`), so substitution already corrected them -
        they just have to be traversed to reach the Functions underneath.

        Mutates in place; the caller owns a freshly expanded copy.
        """
        match node:
            case list() | tuple():
                for item in node:
                    self.retype_expression(item)
            case Function(arguments=arguments):
                self.retype_expression(arguments)
                self._retype_function(node)
            case Parenthetical(content=content) | FunctionCallWrapper(content=content):
                self.retype_expression(content)
            case BareCondition():
                self._retype_bare_condition(node)
            case Comparison(left=left, right=right) | Conditional(
                left=left, right=right
            ):
                self.retype_expression(left)
                self.retype_expression(right)
            case Between(left=left, low=low, high=high):
                self.retype_expression(left)
                self.retype_expression(low)
                self.retype_expression(high)
            case WhereClause(conditional=conditional):
                self.retype_expression(conditional)
            case OrderItem(expr=expr) | CaseElse(expr=expr):
                self.retype_expression(expr)
            case NumberingWindowItem(arguments=arguments, over=over, order_by=order_by):
                self.retype_expression(arguments)
                self.retype_expression(over)
                self.retype_expression(order_by)
            case NavigationWindowItem(content=content, over=over, order_by=order_by):
                self.retype_expression(content)
                self.retype_expression(over)
                self.retype_expression(order_by)
            case CaseSimpleWhen(value_expr=value_expr, expr=expr):
                self.retype_expression(value_expr)
                self.retype_expression(expr)
            case CaseWhen(comparison=comparison, expr=expr):
                self.retype_expression(comparison)
                self.retype_expression(expr)
            case AggregateWrapper(function=function, by=by):
                self.retype_expression(function)
                self.retype_expression(by)
            case FilterItem(content=content, where=where):
                self.retype_expression(content)
                self.retype_expression(where)
            case SubselectItem(content=content, where=where, order_by=order_by):
                self.retype_expression(content)
                self.retype_expression(where)
                self.retype_expression(order_by)

    def _retype_function(self, node: Function) -> None:
        """Recompute one Function's output type against its now-bound arguments.

        An operator missing from the registry, or a type left underivable by an
        UndefinedConcept, keeps whatever declaration time produced - this pass
        adds checks, it never invents a stricter failure than an inline
        expression would hit.
        """
        config = FUNCTION_REGISTRY.get(node.operator)
        if config is None:
            return
        derived = self._derive_output_type(node.operator, list(node.arguments), config)
        if derived is not None:
            node.output_datatype = derived
        node.validate_arguments()

    def _derive_output_type(
        self, operator: FunctionType, args: list[Any], config: FunctionConfig
    ) -> CONCRETE_TYPES | None:
        """Compute a function's output type from already-processed arguments.

        Returns None when an UndefinedConcept argument is what made the type
        underivable - the caller emits an UNKNOWN-typed Function so select
        finalization reports the clean UndefinedConceptException (with
        suggestions) rather than a confusing type error masking it (e.g.
        coalesce's same-type check on {STRING, UNKNOWN}). Functions whose
        output type is independent of that arg (e.g. CAST to an explicit
        target) compute fine and keep their real type.
        """
        final: CONCRETE_TYPES
        try:
            if config.output_type_function:
                final = config.output_type_function(args)
            elif config.output_type:
                final = config.output_type
            else:
                final = merge_datatypes([arg_to_datatype(x) for x in args])
        except Exception:
            if not any(isinstance(x, UndefinedConcept) for x in args):
                raise
            return None
        final = refine_output_type(operator, final, self._resolve_type)
        if operator in (FunctionType.CASE, FunctionType.SIMPLE_CASE):
            self._coerce_case_constant_branches(args, final)
        return final

    def _coerce_case_constant_branches(
        self, branches: list[Any], target: CONCRETE_TYPES
    ) -> None:
        """Wrap literal-constant branch results that were widened to ``target``
        in an explicit CAST, so generated SQL forces the engine type rather
        than relying on implicit coercion of the bare literal."""
        if target.data_type == DataType.UNKNOWN:
            return
        for branch in branches:
            if not isinstance(branch, (CaseWhen, CaseElse, CaseSimpleWhen)):
                continue
            if not _is_literal_constant(branch.expr):
                continue
            current = arg_to_datatype(branch.expr)
            if current == DataType.NULL or current.data_type == target.data_type:
                continue
            cast = self.create_function([branch.expr, target], FunctionType.CAST)
            cast.implicit = True
            branch.expr = cast


def _read_function_target(operator: FunctionType, args: list[Any]) -> DataType | None:
    """`date(s)`, `datetime(s)` and `timestamp(s)` of a string are its cast."""
    target = READ_FUNCTION_TARGETS.get(operator.value)
    if target is None or len(args) != 1:
        return None
    return target if base_type(arg_to_datatype(args[0])) == DataType.STRING else None


def create_function_derived_concept(
    name: str,
    namespace: str,
    operator: FunctionType,
    arguments: list[Concept],
    environment: Environment,
    output_type: CONCRETE_TYPES | None = None,
    output_purpose: Purpose | None = None,
) -> Concept:
    purpose = (
        function_args_to_output_purpose(arguments, environment=environment)
        if output_purpose is None
        else output_purpose
    )
    output_type = arg_to_datatype(arguments[0]) if output_type is None else output_type
    return Concept(
        name=name,
        namespace=namespace,
        datatype=output_type,
        purpose=purpose,
        lineage=Function(
            operator=operator,
            arguments=[x.reference for x in arguments],
            output_datatype=output_type,
            output_purpose=purpose,
            arg_count=len(arguments),
        ),
    )


def argument_to_purpose(arg) -> Purpose:
    match arg:
        case UndefinedConcept():
            return Purpose.UNKNOWN

        case Function(output_purpose=purpose):
            return purpose

        case AggregateWrapper(function=f, by=by):
            # Guard logic for AggregateWrapper
            if by and f.output_purpose == Purpose.METRIC:
                return Purpose.PROPERTY
            return f.output_purpose

        case Parenthetical(content=content):
            return argument_to_purpose(content)

        case (
            NumberingWindowItem()
            | NavigationWindowItem()
            | Conditional()
            | Comparison()
            | Between()
            | FilterItem()
            | RowsetItem()
        ):
            return Purpose.PROPERTY

        case Concept(purpose=base, lineage=lineage):
            # Guard logic for Concept
            if (
                isinstance(lineage, AggregateWrapper)
                and lineage.by
                and base == Purpose.METRIC
            ):
                return Purpose.PROPERTY
            return base

        # Grouping all constant-like types
        case (
            int()
            | float()
            | str()
            | bool()
            | list()
            | NumericType()
            | DataType()
            | DatePart()
            | MagicConstants()
        ):
            return Purpose.CONSTANT

        case _:
            raise ValueError(f"Cannot parse arg purpose for {arg} of type {type(arg)}")


def _is_constant_count_argument(arg: Any, environment: Environment) -> bool:
    """Return whether COUNT's argument names no row identity."""
    if isinstance(arg, FilterItem):
        return _is_constant_count_argument(arg.content, environment)
    if isinstance(arg, Parenthetical):
        return _is_constant_count_argument(arg.content, environment)
    # a CASE branch counts its value; the condition picks rows, it is no row
    if isinstance(arg, (CaseWhen, CaseElse)):
        return _is_constant_count_argument(arg.expr, environment)
    if isinstance(arg, Function):
        if arg.operator == FunctionType.UNNEST:
            return False
        return bool(arg.arguments) and all(
            _is_constant_count_argument(child, environment) for child in arg.arguments
        )
    if isinstance(arg, ConceptRef):
        concept = environment.concepts.get(arg.address)
        return concept is not None and concept.purpose == Purpose.CONSTANT
    if isinstance(arg, Concept):
        return arg.purpose == Purpose.CONSTANT
    return argument_to_purpose(arg) == Purpose.CONSTANT


def function_args_to_output_purpose(args, environment: Environment) -> Purpose:
    has_metric = False
    has_non_constant = False
    has_non_single_row_constant = False
    if not args:
        return Purpose.CONSTANT
    for arg in args:
        if isinstance(arg, ConceptRef):
            arg = environment.concepts[arg.address]
        purpose = argument_to_purpose(arg)
        if purpose == Purpose.METRIC:
            has_metric = True
        if purpose != Purpose.CONSTANT:
            has_non_constant = True
        if isinstance(arg, Concept) and arg.granularity != Granularity.SINGLE_ROW:
            has_non_single_row_constant = True
    if args and not has_non_constant and not has_non_single_row_constant:
        return Purpose.CONSTANT
    if has_metric:
        return Purpose.METRIC
    return Purpose.PROPERTY


def try_create_auto_derived(
    parent: Concept, suffix: str, environment: Environment
) -> Concept | None:
    """Try to create a derived concept from a parent and suffix.

    If the suffix matches a single-arg function valid for the parent's
    datatype, returns the derived Concept. Otherwise returns None."""
    from trilogy.core.models.author.concept import Grain

    try:
        ftype = FunctionType(suffix)
    except ValueError:
        return None

    config = FUNCTION_REGISTRY.get(ftype)
    if not config or config.arg_count != 1:
        return None

    parent_dt = parent.output_datatype
    valid = config.valid_inputs
    if isinstance(valid, list):
        if valid and parent_dt not in valid[0]:
            return None
    elif isinstance(valid, set) and parent_dt not in valid:
        return None

    func = FunctionFactory(environment).create_function(args=[parent], operator=ftype)

    if ftype in FunctionClass.AGGREGATE_FUNCTIONS.value:
        return Concept(
            name=f"{parent.name}.{suffix}",
            datatype=func.output_datatype,
            purpose=Purpose.METRIC,
            lineage=func,
            grain=Grain(),
            namespace=parent.namespace,
            keys=set(),
        )

    purpose = (
        Purpose.CONSTANT
        if parent.purpose == Purpose.CONSTANT
        else (func.output_purpose or Purpose.PROPERTY)
    )
    return Concept(
        name=f"{parent.name}.{suffix}",
        datatype=func.output_datatype,
        purpose=purpose,
        lineage=func,
        grain=parent.grain,
        namespace=parent.namespace,
        keys={parent.address},
    )


def auto_derived_in(
    concepts: EnvironmentConceptDict, parent: Concept, suffix: str
) -> Concept | None:
    """`try_create_auto_derived` for a concept dictionary read on its own:
    the function is created against an environment of just those concepts."""
    return try_create_auto_derived(
        parent, suffix, environment=Environment(concepts=concepts)
    )
