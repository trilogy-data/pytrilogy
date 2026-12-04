"""House rule: no `getattr`. Reach an attribute through the type that has it;
walk an object's fields with `trilogy.utility.field_values`."""

import ast
from pathlib import Path

ROOT = Path(__file__).parent.parent
SCANNED = ("trilogy", "tests", "local_scripts")


def _getattr_lines(path: Path) -> list[int]:
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    return [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "getattr"
    ]


def test_no_getattr():
    offenders = [
        f"{path.relative_to(ROOT).as_posix()}:{line}"
        for folder in SCANNED
        for path in sorted((ROOT / folder).rglob("*.py"))
        for line in _getattr_lines(path)
    ]
    assert not offenders, offenders
