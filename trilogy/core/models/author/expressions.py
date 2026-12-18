"""The expression unions the author models read (`Expr`, `FuncArgs`), a custom
function's argument binding, and the replacement pairs a walk applies."""

from __future__ import annotations

import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime
from types import ModuleType
from typing import Any

from trilogy.constants import MagicConstants
from trilogy.core.enums import DatePart, Ordering
from trilogy.core.models.author import concept, conditions, functions, lineage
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


def _share_model_names() -> None:
    """The model modules name each other for the type checker alone, but
    pydantic resolves a dataclass's annotations in its module's globals: once
    every model exists, each module sees the package's names."""
    modules = (concept, functions, conditions, lineage, sys.modules[__name__])
    names = {
        name: value
        for module in modules
        for name, value in vars(module).items()
        if not name.startswith("__") and not isinstance(value, ModuleType)
    }
    for module in modules:
        for name, value in names.items():
            vars(module).setdefault(name, value)


_share_model_names()
install_dataclass_deepcopy(globals())
