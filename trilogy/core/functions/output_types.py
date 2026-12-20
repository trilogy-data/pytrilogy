"""What the python side still decides about a function's type; the rules
themselves are `rust_typing`."""

from datetime import date, datetime
from decimal import Decimal
from typing import Any

from trilogy.core.models.core import StructType, arg_to_datatype

LITERAL_CONSTANT_TYPES = (bool, int, float, str, bytes, Decimal, date, datetime)


def _is_literal_constant(expr: Any) -> bool:
    return isinstance(expr, LITERAL_CONSTANT_TYPES)


def create_struct_output(args: list[Any]) -> StructType:
    """A struct's `fields_map` holds its argument expressions, which do not
    cross to Rust, so it is built here."""
    zipped = dict(zip(args[1::2], args[::2]))
    types = [arg_to_datatype(x) for x in args[::2]]
    return StructType(fields=types, fields_map=zipped)
