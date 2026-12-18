"""User-defined functions and types."""

from __future__ import annotations

import copy
import sys
from dataclasses import dataclass
from dataclasses import field as dc_field
from functools import cache
from types import ModuleType
from typing import TYPE_CHECKING, Any

from trilogy.constants import DEFAULT_NAMESPACE
from trilogy.core.enums import ComparisonOperator, FunctionType
from trilogy.core.models.author import (
    concept,
    conditions,
    expressions,
    functions,
    lineage,
)
from trilogy.core.models.author.concept import (
    ConceptArgs,
    ConceptRef,
    Namespaced,
    ReferenceReplaceable,
    address_with_namespace,
)
from trilogy.core.models.author.expressions import ArgBinding, Expr
from trilogy.core.models.author.lineage import SubselectItem
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    DataType,
    TraitDataType,
    arg_to_datatype,
    constant_domain_violation,
)

if TYPE_CHECKING:
    from trilogy.core.models.author.expressions import ReferenceReplacements


class CustomFunctionFactory:
    def __init__(
        self,
        function: Expr,
        namespace: str,
        function_arguments: list[ArgBinding],
        name: str,
    ):
        self.namespace = namespace
        self.function = function
        self.function_arguments = function_arguments
        self.name = name

    def with_namespace(self, namespace: str) -> CustomFunctionFactory:
        # Copy, never mutate: the source environment is shared across import
        # edges, so rewriting in place re-prefixes arguments once per edge.
        return CustomFunctionFactory(
            function=(
                self.function.with_namespace(namespace)
                if isinstance(self.function, Namespaced)
                else self.function
            ),
            namespace=namespace,
            function_arguments=[
                x.with_namespace(namespace) for x in self.function_arguments
            ],
            name=self.name,
        )

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "namespace": self.namespace,
            "function": _expr_adapter().dump_python(self.function, mode="json"),
            "function_arguments": [
                _arg_binding_adapter().dump_python(a, mode="json")
                for a in self.function_arguments
            ],
        }

    @classmethod
    def from_dict(cls, data: dict) -> CustomFunctionFactory:
        return cls(
            name=data["name"],
            namespace=data["namespace"],
            function=_expr_adapter().validate_python(data["function"]),
            function_arguments=[
                _arg_binding_adapter().validate_python(a)
                for a in data["function_arguments"]
            ],
        )

    def __call__(self, *creation_args: ArgBinding | Expr):
        from dataclasses import is_dataclass

        from trilogy.core.exceptions import FunctionArgumentException

        nout = (
            copy.deepcopy(self.function)
            if is_dataclass(self.function)
            else self.function
        )
        creation_arg_list: list[ArgBinding | Expr] = list(creation_args)
        if len(creation_args) < len(self.function_arguments):
            for binding in self.function_arguments[len(creation_arg_list) :]:
                if binding.default is None:
                    raise ValueError(f"Missing argument {binding.name}")

                creation_arg_list.append(binding.default)
        for arg_idx, arg in enumerate(self.function_arguments):
            if not arg.datatype or arg.datatype == DataType.UNKNOWN:
                continue
            if arg_idx > len(creation_arg_list):
                continue
            comparison = arg_to_datatype(creation_arg_list[arg_idx])
            if comparison != arg.datatype:
                raise FunctionArgumentException(
                    f"Invalid type passed into custom function @{self.name} in position {arg_idx+1} for argument {arg.name}, expected {arg.datatype}, got {comparison}"
                )
            if isinstance(arg.datatype, TraitDataType) and not (
                isinstance(comparison, TraitDataType)
                and all(x in comparison.traits for x in arg.datatype.traits)
            ):
                raise FunctionArgumentException(
                    f"Invalid argument type passed into custom function @{self.name} in position {arg_idx+1} for argument {arg.name}, expected traits {arg.datatype.traits}, got {comparison}"
                )
            violation = constant_domain_violation(
                arg.datatype, ComparisonOperator.EQ, creation_arg_list[arg_idx]
            )
            if violation:
                raise FunctionArgumentException(
                    f"Invalid argument passed into custom function @{self.name} in "
                    f"position {arg_idx+1} for argument {arg.name}: {violation}"
                )

        if isinstance(nout, ReferenceReplaceable) and creation_arg_list:
            replacements: ReferenceReplacements = [
                (
                    (
                        f"{DEFAULT_NAMESPACE}.{self.function_arguments[idx].name}"
                        if self.namespace == DEFAULT_NAMESPACE
                        else self.function_arguments[idx].name
                    ),
                    x,
                )
                for idx, x in enumerate(creation_arg_list)
            ]
            nout = nout.with_reference_replacement(replacements)
        if isinstance(nout, SubselectItem) and creation_arg_list:
            outer: list[ConceptRef] = []
            for x in creation_arg_list:
                if isinstance(x, ConceptRef):
                    outer.append(x)
                elif isinstance(x, ConceptArgs):
                    outer.extend(x.concept_arguments)
            nout.outer_arguments = outer
        return nout


@dataclass
class CustomType:
    name: str
    type: CONCRETE_TYPES | list[CONCRETE_TYPES]
    drop_on: list[FunctionType] = dc_field(default_factory=list)
    add_on: list[FunctionType] = dc_field(default_factory=list)

    def with_namespace(self, namespace: str) -> CustomType:
        return CustomType(
            name=address_with_namespace(self.name, namespace),
            type=self.type,
            drop_on=self.drop_on,
            add_on=self.add_on,
        )


# Building a pydantic schema for these unions costs far more than using it.
@cache
def _expr_adapter() -> Any:
    from pydantic import TypeAdapter

    return TypeAdapter(Expr)


@cache
def _arg_binding_adapter() -> Any:
    from pydantic import TypeAdapter

    return TypeAdapter(ArgBinding)


def _share_model_names() -> None:
    """The model modules name each other for the type checker alone, but
    pydantic resolves a dataclass's annotations in its module's globals: once
    every model exists, each module sees the package's names."""
    modules = (
        concept,
        functions,
        conditions,
        lineage,
        expressions,
        sys.modules[__name__],
    )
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


from trilogy.core.models.copying import install_dataclass_deepcopy

install_dataclass_deepcopy(globals())
