import json
from datetime import date

import pytest

from trilogy.core.enums import FunctionType
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.functions.registry import FUNCTION_REGISTRY
from trilogy.core.functions.rust_typing import decode, encode, function_output_type
from trilogy.core.models.core import (
    CONCRETE_TYPES,
    ArrayType,
    DataType,
    EnumType,
    MapType,
    NumericType,
    StructComponent,
    StructType,
    TraitDataType,
    ValidatedType,
    ValueRange,
)

MONEY = NumericType(precision=15, scale=2)
FIELD = StructComponent(name="a", type=DataType.INTEGER)
TYPES: list[CONCRETE_TYPES] = [
    DataType.STRING,
    MONEY,
    TraitDataType(type=MONEY, traits=["usd"]),
    ArrayType(type=DataType.INTEGER),
    MapType(key_type=DataType.STRING, value_type=MONEY),
    EnumType(type=DataType.INTEGER, values=[1, 2]),
    ValidatedType(type=DataType.INTEGER, ranges=(ValueRange(min=0, max=9),)),
    ValidatedType(
        type=DataType.DATE, ranges=(ValueRange(min=date(2020, 1, 1), max=None),)
    ),
    ValidatedType(type=DataType.STRING, pattern="^a"),
    StructType(fields=[FIELD], fields_map={"a": FIELD}),
]


def no_types(name: str) -> None:
    return None


@pytest.mark.parametrize("datatype", TYPES)
def test_datatypes_round_trip(datatype: CONCRETE_TYPES):
    assert decode(json.loads(encode(datatype, {})), {}) == datatype


@pytest.mark.parametrize("operator", [x for x in FUNCTION_REGISTRY])
def test_every_registered_function_has_a_rule(operator: FunctionType):
    try:
        function_output_type(operator, ["a", "b"], no_types)
    except InvalidSyntaxException as e:
        assert "no typing rule" not in str(e)


def test_unchanged_type_is_the_argument():
    money = [1.5, TraitDataType(type=MONEY, traits=["usd"])]
    cast = function_output_type(FunctionType.CAST, money, no_types)
    assert cast is money[1]


def test_constructed_type():
    made = function_output_type(FunctionType.ARRAY, [1, 2], no_types)
    assert made == ArrayType(type=DataType.INTEGER)


def test_incompatible_arguments_are_refused():
    with pytest.raises(InvalidSyntaxException):
        function_output_type(FunctionType.COALESCE, ["a", 1], no_types)
