from dataclasses import dataclass, field

from trilogy.utility import attribute_values, class_attribute, field_values, unique


class _OneSlot:
    __slots__ = "a"  # noqa: PLC0205


class _Slotted:
    __slots__ = ("a", "b")


class _SlotsAndDict(_Slotted):
    __slots__ = ("__dict__", "__weakref__", "c")


@dataclass
class _Folded:
    x: int
    y: int = field(default=7, init=False)


def test_string_slots_read():
    obj = _OneSlot()
    obj.a = 1
    assert attribute_values(obj) == {"a": 1}


def test_unset_slot_left_out():
    obj = _Slotted()
    obj.a = 1
    assert attribute_values(obj) == {"a": 1}


def test_slots_and_dict_both_read():
    obj = _SlotsAndDict()
    obj.a, obj.b, obj.c = 1, 2, 3
    obj.d = 4
    assert attribute_values(obj) == {"a": 1, "b": 2, "c": 3, "d": 4}


def test_class_attribute_inherited_or_none():
    assert class_attribute(_SlotsAndDict, "__slots__") == (
        "__dict__",
        "__weakref__",
        "c",
    )
    assert class_attribute(_Folded, "missing") is None


def test_field_values_reads_unset_field_from_class():
    obj = _Folded(1)
    assert [(f.name, v) for f, v in field_values(obj)] == [("x", 1), ("y", 7)]


def test_unique_by_string_key():
    obj, twin = _OneSlot(), _OneSlot()
    obj.a = twin.a = "k"
    assert unique([obj, twin], "a") == [obj]
