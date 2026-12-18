import ast
from pathlib import Path

MODELS = Path(__file__).parents[2] / "trilogy" / "core" / "models"
PLANNER = (
    "trilogy.core.processing",
    "trilogy.core.optimizations",
    "trilogy.core.optimization",
    "trilogy.core.query_processor",
)


def _imports(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {
        node.module
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module and node.level == 0
    } | {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }


def test_no_model_imports_the_planner():
    upward = {
        f"{path.relative_to(MODELS)} imports {module}"
        for path in MODELS.rglob("*.py")
        for module in _imports(path)
        if module.startswith(PLANNER)
    }
    assert not upward, sorted(upward)
