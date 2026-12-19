"""The type a function returns, asked of the Rust rules
(`trilogy/scripts/dependency/src/semantic/functions.rs`), which also type
scripts for callers with no python. Datatypes cross as JSON."""

import json
from collections.abc import Callable
from datetime import date, datetime
from functools import lru_cache
from typing import Any

from _preql_import_resolver import function_output_type_json

from trilogy.constants import MagicConstants
from trilogy.core.enums import DatePart, FunctionType
from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.core.models.author.custom import CustomType
from trilogy.core.models.author.functions import CaseElse, CaseSimpleWhen, CaseWhen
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
    arg_to_datatype,
)

LITERAL_CONSTANT_TYPES = (bool, int, float, str, bytes, date, datetime)
CASE_BRANCHES = (CaseWhen, CaseElse, CaseSimpleWhen)
CASES = (FunctionType.CASE, FunctionType.SIMPLE_CASE)
TEMPORAL = {
    DataType.DATE: date.fromisoformat,
    DataType.DATETIME: datetime.fromisoformat,
    DataType.TIMESTAMP: datetime.fromisoformat,
}
SCALARS = {x.value: x for x in DataType}
SCALAR_JSON = {x: f'{{"kind":"scalar","type":"{x.value}"}}' for x in DataType}
SCALAR_OF_JSON = {v: k for k, v in SCALAR_JSON.items()}
# every type sent in one call, by its encoding: a type the rules hand back
# unchanged is returned as the object it came in as
Sent = dict[str, CONCRETE_TYPES]
COMPACT = (",", ":")
ArgSpec = tuple[str, bool, bool, bool, str | None]


def _bound(value: Any) -> Any:
    return value.isoformat() if isinstance(value, (date, datetime)) else value


def _range(value: ValueRange) -> str:
    return f'{{"min":{json.dumps(_bound(value.min))},"max":{json.dumps(_bound(value.max))}}}'


def _encode_inner(datatype: CONCRETE_TYPES, sent: Sent) -> str:
    if isinstance(datatype, NumericType):
        return f'{{"kind":"numeric","precision":{datatype.precision},"scale":{datatype.scale}}}'
    if isinstance(datatype, TraitDataType):
        return f'{{"kind":"trait","type":{encode(datatype.type, sent)},"traits":{json.dumps(datatype.traits, separators=COMPACT)}}}'
    if isinstance(datatype, ArrayType):
        return f'{{"kind":"array","value":{encode(datatype.value_data_type, sent)}}}'
    if isinstance(datatype, MapType):
        return f'{{"kind":"map","key":{encode(datatype.key_data_type, sent)},"value":{encode(datatype.value_data_type, sent)}}}'
    if isinstance(datatype, EnumType):
        return f'{{"kind":"enum","type":{encode(datatype.type, sent)},"values":{json.dumps(datatype.values, separators=COMPACT)}}}'
    if isinstance(datatype, ValidatedType):
        ranges = ",".join(_range(r) for r in datatype.ranges)
        return f'{{"kind":"validated","type":{encode(datatype.type, sent)},"ranges":[{ranges}],"pattern":{json.dumps(datatype.pattern)}}}'
    assert isinstance(datatype, StructType)
    fields = ",".join(
        f'{{"name":{json.dumps(name)},"type":{encode(field, sent)}}}'
        for name, field in datatype.field_types.items()
    )
    return f'{{"kind":"struct","fields":[{fields}]}}'


def encode(datatype: CONCRETE_TYPES, sent: Sent) -> str:
    """`datatype` as the JSON serde writes for it, byte for byte."""
    if isinstance(datatype, DataType):
        return SCALAR_JSON[datatype]
    out = _encode_inner(datatype, sent)
    sent[out] = datatype
    return out


def _ranges(base: CONCRETE_TYPES, raw: list[dict[str, Any]]) -> tuple[ValueRange, ...]:
    read = TEMPORAL.get(base.data_type, lambda x: x)
    return tuple(
        ValueRange(
            min=None if r["min"] is None else read(r["min"]),
            max=None if r["max"] is None else read(r["max"]),
        )
        for r in raw
    )


def decode(raw: dict[str, Any], sent: Sent) -> CONCRETE_TYPES:
    kind = raw["kind"]
    if kind == "scalar":
        return SCALARS[raw["type"]]
    unchanged = sent.get(json.dumps(raw, separators=COMPACT))
    if unchanged is not None:
        return unchanged
    if kind == "numeric":
        return NumericType(precision=raw["precision"], scale=raw["scale"])
    if kind == "trait":
        return TraitDataType(type=decode(raw["type"], sent), traits=raw["traits"])
    if kind == "array":
        return ArrayType(type=decode(raw["value"], sent))
    if kind == "map":
        return MapType(
            key_type=decode(raw["key"], sent), value_type=decode(raw["value"], sent)
        )
    if kind == "enum":
        return EnumType(type=SCALARS[raw["type"]["type"]], values=raw["values"])
    if kind == "validated":
        base = decode(raw["type"], sent)
        return ValidatedType(
            type=base,  # type: ignore[arg-type]
            ranges=_ranges(base, raw["ranges"]),
            pattern=raw["pattern"],
        )
    components = [
        StructComponent(name=f["name"], type=decode(f["type"], sent))
        for f in raw["fields"]
    ]
    return StructType(fields=components, fields_map={c.name: c for c in components})


def _datatype(arg: Any) -> CONCRETE_TYPES:
    try:
        return arg_to_datatype(arg)
    except ValueError:
        return DataType.UNKNOWN


def _text(arg: Any) -> str | None:
    if isinstance(arg, DatePart):
        return arg.value
    return arg if isinstance(arg, str) else None


def _spec(arg: Any, sent: Sent) -> ArgSpec:
    null = isinstance(arg, MagicConstants) and arg == MagicConstants.NULL
    encoded = encode(_datatype(arg), sent)
    return (encoded, isinstance(arg, LITERAL_CONSTANT_TYPES), null, not arg, _text(arg))


def _typed_arguments(operator: FunctionType, args: list[Any]) -> list[Any]:
    """What the rules type: a case is its branch values."""
    if operator not in CASES:
        return args
    return [x.expr for x in args if isinstance(x, CASE_BRANCHES)]


def _traits(sent: Sent) -> set[str]:
    return {t for x in sent.values() if isinstance(x, TraitDataType) for t in x.traits}


@lru_cache(maxsize=4096)
def _ask(
    operator: str,
    args: tuple[ArgSpec, ...],
    drops: tuple[tuple[str, tuple[str, ...]], ...],
) -> str:
    return function_output_type_json(
        operator, list(args), [(name, list(on)) for name, on in drops]
    )


def function_output_type(
    operator: FunctionType,
    args: list[Any],
    type_lookup: Callable[[str], CustomType | None],
) -> CONCRETE_TYPES:
    sent: Sent = {}
    specs = tuple(_spec(x, sent) for x in _typed_arguments(operator, args))
    drops = []
    for trait in sorted(_traits(sent)) if sent else ():
        declared = type_lookup(trait)
        if declared is not None and declared.drop_on:
            drops.append((trait, tuple(x.value for x in declared.drop_on)))
    try:
        answer = _ask(operator.value, specs, tuple(drops))
    except ValueError as e:
        raise InvalidSyntaxException(str(e)) from e
    scalar = SCALAR_OF_JSON.get(answer)
    if scalar is not None:
        return scalar
    unchanged = sent.get(answer)
    if unchanged is not None:
        return unchanged
    return decode(json.loads(answer), sent)
