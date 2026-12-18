import ast
from pathlib import Path

CORE = Path(__file__).parents[2] / "trilogy" / "core"
MODELS = CORE / "models"
PLANNER = (
    "trilogy.core.processing",
    "trilogy.core.optimizations",
    "trilogy.core.optimization",
    "trilogy.core.query_processor",
)
# the parser's leaves: a source-position protocol, its errors, the text renderer
PARSER_LEAVES = (
    "trilogy.parsing.helpers",
    "trilogy.parsing.exceptions",
    "trilogy.parsing.render",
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


def test_core_imports_only_the_parsers_leaves():
    upward = {
        f"{path.relative_to(CORE)} imports {module}"
        for path in CORE.rglob("*.py")
        for module in _imports(path)
        if module.startswith("trilogy.parsing") and module not in PARSER_LEAVES
    }
    assert not upward, sorted(upward)


def test_no_model_imports_concept_construction_at_load():
    upward = {
        f"{path.relative_to(MODELS)} imports {node.module}"
        for path in MODELS.rglob("*.py")
        for node in ast.parse(path.read_text(encoding="utf-8")).body
        if isinstance(node, ast.ImportFrom)
        and (node.module or "").startswith("trilogy.core.construction")
    }
    assert not upward, sorted(upward)


def _runtime_imports(path: Path) -> set[str]:
    """Absolute imports outside an `if TYPE_CHECKING:` block."""
    found: set[str] = set()
    stack: list[ast.AST] = [ast.parse(path.read_text(encoding="utf-8"))]
    while stack:
        node = stack.pop()
        if isinstance(node, ast.If) and ast.unparse(node.test) == "TYPE_CHECKING":
            stack.extend(node.orelse)
            continue
        if isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            found.add(node.module)
        elif isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        stack.extend(ast.iter_child_nodes(node))
    return found


def test_core_runs_no_executor():
    upward = {
        f"{path.relative_to(CORE)} imports {module}"
        for path in CORE.rglob("*.py")
        for module in _runtime_imports(path)
        if module.startswith(("trilogy.execution", "trilogy.executor"))
    }
    assert not upward, sorted(upward)


def test_optimizer_reads_the_dialect_only_through_its_render_probe():
    optimizer = [*(CORE / "optimizations").rglob("*.py"), CORE / "optimization.py"]
    upward = {
        f"{path.relative_to(CORE)} imports {module}"
        for path in optimizer
        if path.name != "render_probe.py"
        for module in _imports(path)
        if module.startswith("trilogy.dialect")
    }
    assert not upward, sorted(upward)
