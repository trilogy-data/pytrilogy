from dataclasses import dataclass, field

from trilogy.parsing.v2.rules.rollup_lift import _substitute


@dataclass
class _Node:
    kept: list[int]
    derived: int = field(default=0, init=False)


def test_substitute_rebuilds_through_init_fields_only():
    node = _Node([1, 3])
    node.derived = 7
    out = _substitute(node, lambda n: 2 if n == 1 else None)
    assert out.kept == [2, 3]
    assert out.derived == 0
