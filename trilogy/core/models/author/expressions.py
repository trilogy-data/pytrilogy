"""The expression unions the author models read (`Expr`, `FuncArgs`), a custom
function's argument binding, and the replacement pairs a walk applies."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

from trilogy.constants import MagicConstants
from trilogy.core.enums import DatePart, Ordering
from trilogy.core.models.author.concept import (
    ConceptRef,
    Namespaced,
    address_with_namespace,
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
    FilterItem,
    Function,
    FunctionCallWrapper,
    WindowItem,
)
from trilogy.core.models.author.lineage import SubselectItem
from trilogy.core.models.copying import install_dataclass_deepcopy
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    ArrayType,
    DataType,
    DataTyped,
    EnumType,
    ListWrapper,
    MapType,
    MapWrapper,
    NumericType,
    TraitDataType,
    TupleWrapper,
    ValidatedType,
    arg_to_datatype,
)


def _case_or_function_parts(
    expr: Function | CaseWhen | CaseSimpleWhen | CaseElse,
) -> list[Any]:
    if isinstance(expr, Function):
        return list(expr.arguments)
    if isinstance(expr, CaseWhen):
        return [expr.comparison, expr.expr]
    if isinstance(expr, CaseSimpleWhen):
        return [expr.value_expr, expr.expr]
    return [expr.expr]


def inline_parts(expr: Any) -> list[Any]:
    """The operands a row-level expression is computed from, one level down."""
    if isinstance(expr, (Function, CaseWhen, CaseSimpleWhen, CaseElse)):
        return _case_or_function_parts(expr)
    if isinstance(expr, (Comparison, Conditional)):
        return [expr.left, expr.right]
    if isinstance(expr, Between):
        return [expr.left, expr.low, expr.high]
    if isinstance(expr, (Parenthetical, FunctionCallWrapper)):
        return [expr.content]
    return []


@dataclass
class ArgBinding(Namespaced, DataTyped):
    name: str
    default: Expr | None = None
    datatype: CONCRETE_TYPES = DataType.UNKNOWN

    def with_namespace(self, namespace):
        return ArgBinding(
            name=address_with_namespace(self.name, namespace),
            default=(
                self.default.with_namespace(namespace)
                if isinstance(self.default, Namespaced)
                else self.default
            ),
        )

    @property
    def output_datatype(self):
        if self.default is not None:
            return arg_to_datatype(self.default)
        return self.datatype


Expr = (
    MagicConstants
    | bool
    | int
    | str
    | float
    | date
    | datetime
    | TupleWrapper
    | ListWrapper
    | MapWrapper
    | WindowItem
    | FilterItem
    | SubselectItem
    | ConceptRef
    | Comparison
    | Conditional
    | Between
    | FunctionCallWrapper
    | Parenthetical
    | Function
    | AggregateWrapper
    | CaseWhen
    | CaseElse
)


# (source-address, replacement-value) pairs applied in one tree traversal
ReferenceReplacements = Sequence[tuple[str, Expr | ArgBinding]]


FuncArgs = (
    ConceptRef
    | AggregateWrapper
    | Function
    | FunctionCallWrapper
    | Parenthetical
    | CaseSimpleWhen
    | CaseWhen
    | CaseElse
    | WindowItem
    | FilterItem
    | bool
    | int
    | float
    | DatePart
    | str
    | date
    | datetime
    | MapWrapper[Any, Any]
    | TraitDataType
    | DataType
    | ArrayType
    | MapType
    | NumericType
    | EnumType
    | ValidatedType
    | ListWrapper[Any]
    | TupleWrapper[Any]
    | Comparison
    | Conditional
    | Between
    | MagicConstants
    | ArgBinding
    | Ordering
    | SubselectItem
)


install_dataclass_deepcopy(globals())
