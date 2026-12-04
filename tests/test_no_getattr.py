"""House rule: no `getattr`. Reach an attribute through the type that has it.
The one exception is `trilogy.utility.field_values`, which reads a dataclass's
own declared fields: a slotted dataclass has no other way to read one by name."""

import ast
from pathlib import Path

ROOT = Path(__file__).parent.parent
SCANNED = ("trilogy", "tests", "local_scripts")
ALLOWED = {("trilogy/utility.py", "field_values")}


def _getattr_calls(path: Path) -> list[tuple[str, int]]:
    tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    lines = [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "getattr"
    ]
    scopes = [
        (node.name, node.lineno, node.end_lineno or node.lineno)
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    ]
    return [
        (next((name for name, a, b in scopes if a <= line <= b), ""), line)
        for line in lines
    ]


def test_no_getattr():
    offenders = []
    for folder in SCANNED:
        for path in sorted((ROOT / folder).rglob("*.py")):
            relative = path.relative_to(ROOT).as_posix()
            for scope, line in _getattr_calls(path):
                if (relative, scope) not in ALLOWED:
                    offenders.append(f"{relative}:{line}")
    assert not offenders, offenders
