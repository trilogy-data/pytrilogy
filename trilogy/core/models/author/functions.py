"""Author functions: calls, the aggregate wrapper, windows, CASE, ordering and
filters, and the type checks a call's arguments pass."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field as dc_field
from typing import TYPE_CHECKING, Any

from trilogy.core.enums import (
    NAVIGATION_WINDOW_TYPES,
    NUMBERING_WINDOW_TYPES,
    AggregateGroupingMode,
    ComparisonOperator,
    DatePart,
    FunctionClass,
    FunctionType,
    InfiniteFunctionArgs,
    Ordering,
    Purpose,
    WindowOrder,
    WindowType,
)
from trilogy.core.models.author.concept import (
    Concept,
    ConceptArgs,
    ConceptRef,
    Namespaced,
    ReferenceReplaceable,
    _by_item_normalize,
    _by_item_with_namespace,
    _by_item_with_reference_replacement,
    _concept_to_ref,
    get_concept_arguments,
)
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    TYPEDEF_TYPES,
    ArrayType,
    DataType,
    DataTyped,
    EnumType,
    MapType,
    NumericType,
    StructType,
    TraitDataType,
    ValidatedType,
    arg_to_datatype,
    is_compatible_datatype,
    is_struct,
    merge_datatypes,
)

if TYPE_CHECKING:
    from trilogy.core.models.author.conditions import (
        Between,
        Comparison,
        Conditional,
        SubselectComparison,
        WhereClause,
    )
    from trilogy.core.models.author.expressions import (
        Expr,
        FuncArgs,
        ReferenceReplacements,
    )


@dataclass
class OrderItem(ReferenceReplaceable, ConceptArgs, Namespaced):
    # this needs to be a full concept as it may not exist in environment
    expr: Expr
    order: Ordering

    def __post_init__(self):
        if isinstance(self.expr, Concept):
            self.expr = self.expr.reference
        if not isinstance(self.order, Ordering):
            self.order = Ordering(self.order)

    def with_namespace(self, namespace: str) -> OrderItem:
        return OrderItem(
            expr=(
                self.expr.with_namespace(namespace)
                if isinstance(self.expr, Namespaced)
                else self.expr
            ),
            order=self.order,
        )

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return OrderItem(
            expr=(
                self.expr.with_reference_replacement(replacements)
                if isinstance(self.expr, ReferenceReplaceable)
                else self.expr
            ),
            order=self.order,
        )

    @property
    def concept_arguments(self) -> Sequence[ConceptRef]:
        return get_concept_arguments(self.expr)

    @property
    def row_arguments(self) -> Sequence[ConceptRef]:
        if isinstance(self.expr, ConceptArgs):
            return self.expr.row_arguments
        return self.concept_arguments

    @property
    def existence_arguments(self) -> Sequence[tuple[ConceptRef, ...]]:
        if isinstance(self.expr, ConceptArgs):
            return self.expr.existence_arguments
        return []

    @property
    def output_datatype(self):
        return arg_to_datatype(self.expr)


@dataclass
class NumberingWindowItem(DataTyped, ConceptArgs, ReferenceReplaceable, Namespaced):
    type: WindowType
    arguments: list[ConceptRef]
    order_by: list[OrderItem]
    # `over` accepts both bare references (`ConceptRef`) and arbitrary
    # expressions (`Function`, `AggregateWrapper`, ...). Expressions are
    # materialized into factory-local concepts at build time; we deliberately
    # keep them un-materialized at parse time so the environment isn't mutated.
    over: list[Any] = dc_field(default_factory=list)

    def __post_init__(self):
        assert (
            self.type in NUMBERING_WINDOW_TYPES
        ), f"NumberingWindowItem requires a numbering window type, got {self.type}"
        self.arguments = [_concept_to_ref(x) for x in self.arguments]
        self.over = [
            _concept_to_ref(x) if isinstance(x, (Concept, ConceptRef)) else x
            for x in self.over
        ]

    def __str__(self):
        return self.__repr__()

    def __repr__(self):
        return f"{self.type.value}({self.arguments}) over {self.over} order {self.order_by}"

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return NumberingWindowItem(
            type=self.type,
            arguments=[
                x.with_reference_replacement(replacements) for x in self.arguments
            ],
            over=[x.with_reference_replacement(replacements) for x in self.over],
            order_by=[
                x.with_reference_replacement(replacements) for x in self.order_by
            ],
        )

    def with_namespace(self, namespace: str) -> NumberingWindowItem:
        return NumberingWindowItem(
            type=self.type,
            arguments=[x.with_namespace(namespace) for x in self.arguments],
            over=[x.with_namespace(namespace) for x in self.over],
            order_by=[x.with_namespace(namespace) for x in self.order_by],
        )

    @property
    def concept_arguments(self) -> list[ConceptRef]:
        output: list[ConceptRef] = []
        for arg in self.arguments:
            output += get_concept_arguments(arg)
        for order in self.order_by:
            output += get_concept_arguments(order)
        for item in self.over:
            output += get_concept_arguments(item)
        return output

    @property
    def output_datatype(self):
        return DataType.INTEGER


@dataclass
class NavigationWindowItem(DataTyped, ConceptArgs, ReferenceReplaceable, Namespaced):
    type: WindowType
    content: FuncArgs
    order_by: list[OrderItem]
    # `over` accepts both bare references (`ConceptRef`) and arbitrary
    # expressions; expressions are materialized at build time, not parse time.
    over: list[Any] = dc_field(default_factory=list)
    offset: int | None = None

    def __post_init__(self):
        assert (
            self.type in NAVIGATION_WINDOW_TYPES
        ), f"NavigationWindowItem requires a navigation window type, got {self.type}"
        if isinstance(self.content, Concept):
            self.content = ConceptRef(
                address=self.content.address, datatype=self.content.datatype
            )
        self.over = [
            _concept_to_ref(x) if isinstance(x, (Concept, ConceptRef)) else x
            for x in self.over
        ]

    def __str__(self):
        return self.__repr__()

    def __repr__(self):
        return f"{self.type.value}({self.content}, offset={self.offset}) over {self.over} order {self.order_by}"

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return NavigationWindowItem(
            type=self.type,
            content=(
                self.content.with_reference_replacement(replacements)
                if isinstance(self.content, ReferenceReplaceable)
                else self.content
            ),
            over=[x.with_reference_replacement(replacements) for x in self.over],
            order_by=[
                x.with_reference_replacement(replacements) for x in self.order_by
            ],
            offset=self.offset,
        )

    def with_namespace(self, namespace: str) -> NavigationWindowItem:
        return NavigationWindowItem(
            type=self.type,
            content=(
                self.content.with_namespace(namespace)
                if isinstance(self.content, Namespaced)
                else self.content
            ),
            over=[x.with_namespace(namespace) for x in self.over],
            order_by=[x.with_namespace(namespace) for x in self.order_by],
            offset=self.offset,
        )

    @property
    def concept_arguments(self) -> list[ConceptRef]:
        output: list[ConceptRef] = []
        output += get_concept_arguments(self.content)
        for order in self.order_by:
            output += get_concept_arguments(order)
        for item in self.over:
            output += get_concept_arguments(item)
        return output

    @property
    def output_datatype(self):
        if self.type in (WindowType.COUNT, WindowType.COUNT_DISTINCT):
            return DataType.INTEGER
        return self.content.output_datatype


# Window function expressions split by SQL semantics:
# - NumberingWindowItem: rank/dense_rank/row_number — `name() over (...)` (no input).
# - NavigationWindowItem: lag/lead/sum/count/avg/max/min — `name(field) over (...)`.
# Use isinstance(x, WindowItem) to check for any window expression.
WindowItem = NumberingWindowItem | NavigationWindowItem


def get_basic_type(
    type: CONCRETE_TYPES | DataTyped,
) -> DataType:
    if isinstance(type, ArrayType):
        return DataType.ARRAY
    if isinstance(type, StructType):
        return DataType.STRUCT
    if isinstance(type, MapType):
        return DataType.MAP
    if isinstance(type, NumericType):
        return DataType.NUMERIC
    if isinstance(type, EnumType):
        return get_basic_type(type.type)
    if isinstance(type, ValidatedType):
        return get_basic_type(type.type)
    if isinstance(type, TraitDataType):
        return get_basic_type(type.type)
    if isinstance(type, DataTyped):
        return get_basic_type(type.output_datatype)  # type: ignore[attr-defined]
    return type


@dataclass
class CaseSimpleWhen(Namespaced, ConceptArgs, DataTyped, ReferenceReplaceable):
    value_expr: Expr
    expr: Expr

    def __post_init__(self):
        if isinstance(self.expr, Concept):
            self.expr = self.expr.reference

    @property
    def output_datatype(self):
        return arg_to_datatype(self.expr)

    def __str__(self):
        return self.__repr__()

    def __repr__(self):
        return f"WHEN {self.value_expr!s} {self.expr!s}"

    @property
    def concept_arguments(self):
        return get_concept_arguments(self.value_expr) + get_concept_arguments(self.expr)

    def with_namespace(self, namespace: str) -> CaseSimpleWhen:
        return CaseSimpleWhen(
            value_expr=(
                self.value_expr.with_namespace(namespace)
                if isinstance(self.value_expr, Namespaced)
                else self.value_expr
            ),
            expr=(
                self.expr.with_namespace(namespace)
                if isinstance(
                    self.expr,
                    Namespaced,
                )
                else self.expr
            ),
        )

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return CaseSimpleWhen(
            value_expr=(
                self.value_expr.with_reference_replacement(replacements)
                if isinstance(self.value_expr, ReferenceReplaceable)
                else self.value_expr
            ),
            expr=(
                self.expr.with_reference_replacement(replacements)
                if isinstance(self.expr, ReferenceReplaceable)
                else self.expr
            ),
        )


@dataclass
class CaseWhen(Namespaced, DataTyped, ConceptArgs, ReferenceReplaceable):
    comparison: Conditional | SubselectComparison | Comparison | Between
    expr: Expr

    def __post_init__(self):
        if isinstance(self.expr, Concept):
            self.expr = self.expr.reference

    @property
    def output_datatype(self):
        return arg_to_datatype(self.expr)

    def __str__(self):
        return self.__repr__()

    def __repr__(self):
        return f"WHEN {self.comparison!s} THEN {self.expr!s}"

    @property
    def concept_arguments(self):
        return get_concept_arguments(self.comparison) + get_concept_arguments(self.expr)

    def with_namespace(self, namespace: str) -> CaseWhen:
        return CaseWhen(
            comparison=self.comparison.with_namespace(namespace),
            expr=(
                self.expr.with_namespace(namespace)
                if isinstance(
                    self.expr,
                    Namespaced,
                )
                else self.expr
            ),
        )

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return CaseWhen(
            comparison=self.comparison.with_reference_replacement(replacements),
            expr=(
                self.expr.with_reference_replacement(replacements)
                if isinstance(self.expr, ReferenceReplaceable)
                else self.expr
            ),
        )


@dataclass
class CaseElse(Namespaced, ConceptArgs, DataTyped, ReferenceReplaceable):
    expr: Expr
    # this ensures that it's easily differentiable from CaseWhen
    discriminant: ComparisonOperator = dc_field(
        default_factory=lambda: ComparisonOperator.ELSE
    )

    def __post_init__(self):
        if isinstance(self.expr, Concept):
            self.expr = ConceptRef(
                address=self.expr.address, datatype=self.expr.datatype
            )

    def __str__(self):
        return self.__repr__()

    def __repr__(self):
        return f"ELSE {self.expr!s}"

    @property
    def output_datatype(self):
        return arg_to_datatype(self.expr)

    @property
    def concept_arguments(self):
        return get_concept_arguments(self.expr)

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return CaseElse(
            discriminant=self.discriminant,
            expr=(
                self.expr.with_reference_replacement(replacements)
                if isinstance(self.expr, ReferenceReplaceable)
                else self.expr
            ),
        )

    def with_namespace(self, namespace: str) -> CaseElse:
        return CaseElse(
            discriminant=self.discriminant,
            expr=(
                self.expr.with_namespace(namespace)
                if isinstance(
                    self.expr,
                    Namespaced,
                )
                else self.expr
            ),
        )


def type_to_pretty(dtype: TYPEDEF_TYPES):
    return str(dtype)


def args_to_pretty(input: set[DataType | ArrayType | MapType]) -> str:
    return ", ".join(
        sorted([f"'{type_to_pretty(x)}'" for x in input if x != DataType.UNKNOWN])
    )


def validate_contains_arguments(arguments: Sequence[Any]) -> None:
    """contains() is overloaded: substring on a string, membership on an array.

    The second argument's valid type depends on the first, so it is checked
    here rather than through positional valid_inputs."""
    from trilogy.core.exceptions import FunctionArgumentException

    if len(arguments) != 2:
        return
    haystack = arg_to_datatype(arguments[0])
    needle = arg_to_datatype(arguments[1])
    # an untyped argument (an unbound custom-function parameter) picks no
    # overload; the body is re-validated once expansion binds a real type
    if haystack == DataType.UNKNOWN:
        return
    expected: CONCRETE_TYPES = (
        haystack.value_data_type if isinstance(haystack, ArrayType) else DataType.STRING
    )
    if is_compatible_datatype(expected, needle):
        return
    raise FunctionArgumentException(
        f"Invalid argument type '{needle}' passed into CONTAINS function in position 2;"
        f" searching a '{haystack}' expects '{expected}'."
    )


def _matches_valid_type(
    datatype: CONCRETE_TYPES,
    valid_types: set[DataType | ArrayType | MapType],
) -> bool:
    for valid_type in valid_types:
        if isinstance(valid_type, ArrayType):
            if isinstance(datatype, ArrayType) and get_basic_type(
                datatype.type
            ) == get_basic_type(valid_type.type):
                return True
        elif get_basic_type(datatype) == get_basic_type(valid_type):
            return True
    return False


@dataclass
class Function(DataTyped, ConceptArgs, ReferenceReplaceable, Namespaced):
    operator: FunctionType
    output_datatype: CONCRETE_TYPES
    output_purpose: Purpose
    arguments: Sequence[FuncArgs]
    arg_count: int = 1
    valid_inputs: (
        set[DataType | ArrayType | MapType]
        | list[set[DataType | ArrayType | MapType]]
        | None
    ) = None
    # Inserted by the parser, not written: the renderer leaves it out.
    implicit: bool = dc_field(default=False, compare=False, repr=False)
    # the `@name` an array function's lambda was written as
    lambda_name: str | None = dc_field(default=None, compare=False, repr=False)
    # trailing arguments the parser filled with their defaults
    defaulted: int = dc_field(default=0, compare=False, repr=False)

    def __post_init__(self):
        from trilogy.core.models.build.concept import BuildConcept

        final = []
        for x in self.arguments:
            if isinstance(x, Concept) and not isinstance(x, BuildConcept):
                final.append(x.reference)
            else:
                final.append(x)
        self.arguments = final

    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> Any:
        from pydantic_core import core_schema

        schema = handler(source_type)

        def _validate(v: Function) -> Function:
            v.validate_arguments()
            return v

        return core_schema.no_info_after_validator_function(_validate, schema)

    def validate_arguments(self) -> None:
        """Run full argument type validation - called from parser."""
        from trilogy.core.exceptions import FunctionArgumentException
        from trilogy.parsing.exceptions import ParseError

        arg_count = len(self.arguments)
        target_arg_count = self.arg_count
        operator_name = self.operator.name
        valid_inputs = self.valid_inputs

        if valid_inputs is None:
            return

        if (
            not arg_count <= target_arg_count
            and target_arg_count != InfiniteFunctionArgs
        ):
            raise ParseError(
                f"Incorrect argument count to {operator_name} function, expects"
                f" {target_arg_count}, got {arg_count}"
            )
        if isinstance(valid_inputs, set):
            valid_inputs = [valid_inputs for _ in self.arguments]
        elif not valid_inputs:
            return
        for idx, arg in enumerate(self.arguments):
            while isinstance(arg, FilterItem):
                arg = arg.content
            if isinstance(arg, ConceptRef):
                if arg.datatype == DataType.UNKNOWN:
                    continue
                if not _matches_valid_type(arg.datatype, valid_inputs[idx]):
                    raise FunctionArgumentException(
                        f"Invalid argument type '{arg.datatype}' passed into {operator_name} function in position {idx+1}"
                        f" from concept: {arg.address}. Valid: {args_to_pretty(valid_inputs[idx])}."
                    )
            if (
                isinstance(arg, Function)
                and arg.output_datatype != DataType.UNKNOWN
                and not _matches_valid_type(arg.output_datatype, valid_inputs[idx])
            ):
                raise FunctionArgumentException(
                    f"Invalid argument type {arg.output_datatype}' passed into"
                    f" {operator_name} function from function {arg.operator.name} in position {idx+1}. Valid: {args_to_pretty(valid_inputs[idx])}"
                )
            comparisons: list[tuple[type, DataType]] = [
                (str, DataType.STRING),
                (int, DataType.INTEGER),
                (float, DataType.FLOAT),
                (bool, DataType.BOOL),
                (DatePart, DataType.DATE_PART),
            ]
            for ptype, dtype in comparisons:
                if (
                    isinstance(arg, ptype)
                    and get_basic_type(dtype) in valid_inputs[idx]
                ):
                    break
                elif isinstance(arg, ptype):
                    if isinstance(arg, str) and DataType.DATE_PART in valid_inputs[idx]:
                        if arg not in [x.value for x in DatePart]:
                            pass
                        else:
                            break
                    raise FunctionArgumentException(
                        f'Invalid {dtype} constant passed into {operator_name} "{arg}", expecting one of {valid_inputs[idx]}'
                    )
        if self.operator == FunctionType.CONTAINS:
            validate_contains_arguments(self.arguments)

    def __repr__(self):
        return f'{self.operator.value}({",".join([str(a) for a in self.arguments])})'

    def __str__(self):
        return self.__repr__()

    @property
    def datatype(self):
        return self.output_datatype

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        nargs = [
            (
                c.with_reference_replacement(replacements)
                if isinstance(c, ReferenceReplaceable)
                else c
            )
            for c in self.arguments
        ]
        operator, valid_inputs = self.operator, self.valid_inputs
        if operator == FunctionType.MAP_ACCESS and is_struct(arg_to_datatype(nargs[0])):
            # `m['a']` in a function body, called with a struct
            operator, valid_inputs = FunctionType.ATTR_ACCESS, None
        if self.output_datatype == DataType.UNKNOWN:
            new_output = merge_datatypes([arg_to_datatype(x) for x in nargs])

            if operator == FunctionType.ATTR_ACCESS and isinstance(
                new_output, StructType
            ):
                new_output = new_output.field_types[str(nargs[1])]
            elif operator in (
                FunctionType.MAP_ACCESS,
                FunctionType.INDEX_ACCESS,
            ) and isinstance(new_output, (MapType, ArrayType)):
                new_output = new_output.value_data_type
        else:
            new_output = self.output_datatype
        # this is not ideal - see hacky logic for datatypes above
        # we need to figure out how to patch properly
        # should use function factory, but does not have environment access
        # probably move all datatype resolution to build?

        return Function(
            operator=operator,
            arguments=nargs,
            output_datatype=new_output,
            output_purpose=self.output_purpose,
            valid_inputs=valid_inputs,
            arg_count=self.arg_count,
            **self._written_form(),
        )

    def with_namespace(self, namespace: str) -> Function:
        return Function(
            operator=self.operator,
            arguments=[
                (
                    c.with_namespace(namespace)
                    if isinstance(
                        c,
                        Namespaced,
                    )
                    else c
                )
                for c in self.arguments
            ],
            output_datatype=self.output_datatype,
            output_purpose=self.output_purpose,
            valid_inputs=self.valid_inputs,
            arg_count=self.arg_count,
            **self._written_form(),
        )

    def _written_form(self) -> dict[str, Any]:
        return {
            "implicit": self.implicit,
            "lambda_name": self.lambda_name,
            "defaulted": self.defaulted,
        }

    @property
    def concept_arguments(self) -> list[ConceptRef]:
        base = []
        for arg in self.arguments:
            base += get_concept_arguments(arg)
        return base

    @property
    def alias_arguments(self) -> Sequence[ConceptRef]:
        if self.operator == FunctionType.ALIAS:
            return self.concept_arguments
        return []

    @property
    def is_aggregate_lineage(self) -> bool:
        return self.operator in FunctionClass.AGGREGATE_FUNCTIONS.value


@dataclass
class FunctionCallWrapper(
    DataTyped,
    ConceptArgs,
    ReferenceReplaceable,
    Namespaced,
):
    content: Expr
    name: str
    args: list[Expr]

    def __str__(self):
        return f'@{self.name}({",".join([str(x) for x in self.args])})'

    def with_namespace(self, namespace) -> FunctionCallWrapper:
        return FunctionCallWrapper(
            content=(
                self.content.with_namespace(namespace)
                if isinstance(self.content, Namespaced)
                else self.content
            ),
            name=self.name,
            args=[
                x.with_namespace(namespace) if isinstance(x, Namespaced) else x
                for x in self.args
            ],
        )

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return FunctionCallWrapper(
            content=(
                self.content.with_reference_replacement(replacements)
                if isinstance(self.content, ReferenceReplaceable)
                else self.content
            ),
            name=self.name,
            args=[
                (
                    x.with_reference_replacement(replacements)
                    if isinstance(x, ReferenceReplaceable)
                    else x
                )
                for x in self.args
            ],
        )

    @property
    def concept_arguments(self) -> Sequence[ConceptRef]:
        base: list[ConceptRef] = []
        x = self.content
        if isinstance(x, ConceptRef):
            base += [x]
        elif isinstance(x, ConceptArgs):
            base += x.concept_arguments
        return base

    @property
    def output_datatype(self):
        return arg_to_datatype(self.content)

    @property
    def unwrapped(self) -> Any:
        return self.content


@dataclass
class AggregateGrouping:
    mode: AggregateGroupingMode = AggregateGroupingMode.STANDARD
    by: list[Any] = dc_field(default_factory=list)
    grouping_sets: list[list[Any]] = dc_field(default_factory=list)

    def __post_init__(self):
        self.by = [_by_item_normalize(item) for item in self.by]
        self.grouping_sets = [
            [_by_item_normalize(item) for item in grouping_set]
            for grouping_set in self.grouping_sets
        ]

    def with_namespace(self, namespace: str) -> AggregateGrouping:
        return AggregateGrouping(
            mode=self.mode,
            by=[x.with_namespace(namespace) for x in self.by],
            grouping_sets=[
                [x.with_namespace(namespace) for x in grouping_set]
                for grouping_set in self.grouping_sets
            ],
        )


@dataclass
class AggregateWrapper(ReferenceReplaceable, DataTyped, ConceptArgs, Namespaced):
    function: Function
    by: list[Any] = dc_field(default_factory=list)
    grouping: AggregateGroupingMode = AggregateGroupingMode.STANDARD
    grouping_sets: list[list[Any]] = dc_field(default_factory=list)
    # Set when `by` was filled from the enclosing select's grain because the
    # author pinned none (`sum(x)` not `sum(x) by ...`). Diagnostic metadata
    # only — excluded from equality so it never changes computation identity.
    grain_inherited: bool = dc_field(default=False, compare=False)

    def __post_init__(self):
        self.by = [_by_item_normalize(item) for item in self.by]
        self.grouping_sets = [
            [_by_item_normalize(item) for item in grouping_set]
            for grouping_set in self.grouping_sets
        ]

    def __str__(self):
        if self.grouping == AggregateGroupingMode.GROUPING_SETS:
            grain_str = [[str(c) for c in group] for group in self.grouping_sets]
        else:
            grain_str = [str(c) for c in self.by] if self.by else "abstract"
        return f"{self.function!s}<{grain_str}>"

    @property
    def datatype(self):
        return self.function.datatype

    @property
    def concept_arguments(self) -> list[ConceptRef]:
        out: list[ConceptRef] = list(self.function.concept_arguments)
        for x in self.by:
            out.extend(get_concept_arguments(x))
        return out

    @property
    def output_datatype(self):
        return self.function.output_datatype

    @property
    def output_purpose(self):
        return self.function.output_purpose

    @property
    def is_aggregate_lineage(self) -> bool:
        return self.function.operator in FunctionClass.AGGREGATE_FUNCTIONS.value

    @property
    def pinned_grain(self) -> set[str] | None:
        # `by` may carry arbitrary expressions; flatten expression entries
        # to their dependent concept addresses for grain purposes (matches
        # the window over-list handling).
        if not self.by:
            return None
        grain_addrs: set[str] = set()
        for c in self.by:
            if isinstance(c, (Concept, ConceptRef)):
                grain_addrs.add(c.address)
            else:
                grain_addrs.update(a.address for a in get_concept_arguments(c))
        return grain_addrs

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return AggregateWrapper(
            function=self.function.with_reference_replacement(replacements),
            by=[_by_item_with_reference_replacement(c, replacements) for c in self.by],
            grouping=self.grouping,
            grouping_sets=[
                [
                    _by_item_with_reference_replacement(c, replacements)
                    for c in grouping_set
                ]
                for grouping_set in self.grouping_sets
            ],
            grain_inherited=self.grain_inherited,
        )

    def with_namespace(self, namespace: str) -> AggregateWrapper:
        return AggregateWrapper(
            function=self.function.with_namespace(namespace),
            by=[_by_item_with_namespace(c, namespace) for c in self.by],
            grouping=self.grouping,
            grouping_sets=[
                [_by_item_with_namespace(c, namespace) for c in grouping_set]
                for grouping_set in self.grouping_sets
            ],
            grain_inherited=self.grain_inherited,
        )


@dataclass
class FilterItem(ReferenceReplaceable, DataTyped, Namespaced, ConceptArgs):
    content: FuncArgs
    where: WhereClause

    def __post_init__(self):
        if isinstance(self.content, Concept):
            self.content = ConceptRef(
                address=self.content.address, datatype=self.content.datatype
            )

    def __str__(self):
        return f"<Filter: {self.content!s} where {self.where!s}>"

    def with_namespace(self, namespace: str) -> FilterItem:
        return FilterItem(
            content=(
                self.content.with_namespace(namespace)
                if isinstance(self.content, Namespaced)
                else self.content
            ),
            where=self.where.with_namespace(namespace),
        )

    def with_reference_replacement(self, replacements: ReferenceReplacements):
        return FilterItem(
            content=(
                self.content.with_reference_replacement(replacements)
                if isinstance(self.content, ReferenceReplaceable)
                else self.content
            ),
            where=self.where.with_reference_replacement(replacements),
        )

    @property
    def output_datatype(self):
        return arg_to_datatype(self.content)

    @property
    def concept_arguments(self):
        if isinstance(self.content, ConceptRef):
            return [self.content] + self.where.concept_arguments
        elif isinstance(self.content, ConceptArgs):
            return self.content.concept_arguments + self.where.concept_arguments
        return self.where.concept_arguments


@dataclass
class Window:
    count: int
    window_order: WindowOrder

    def __str__(self):
        return f"Window<{self.window_order}>"


@dataclass
class WindowItemOver:
    contents: list[ConceptRef]


@dataclass
class WindowItemOrder:
    contents: list[OrderItem]


from trilogy.core.models.copying import install_dataclass_deepcopy

install_dataclass_deepcopy(globals())
