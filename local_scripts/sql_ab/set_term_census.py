"""Report a `set_term_census_plugin` run: the set terms that changed nothing.

    python local_scripts/sql_ab/set_term_census.py /tmp/terms [module-substring]

Sums the per-worker files and prints, with its source text, each `|`, `-`,
`&` (or `|=`, `-=`, `&=`) between sets one side of which was idle at every
evaluation:

- IDLE RIGHT  the right term never added, removed or restricted anything;
- IDLE LEFT   the left term of a `|` or `&` never did.

A site never evaluated on two sets is left out: the run says nothing of it.
"""

from __future__ import annotations

import ast
import glob
import importlib.util
import json
import sys
from collections import Counter
from functools import cache


def _load(prefix: str) -> dict[str, Counter[str]]:
    total: dict[str, Counter[str]] = {
        "reached": Counter(),
        "left_idle": Counter(),
        "right_idle": Counter(),
    }
    for path in glob.glob(f"{prefix}.*.json"):
        with open(path) as fh:
            data = json.load(fh)
        for name, counts in total.items():
            counts.update(data[name])
    return total


@cache
def _nodes(module: str) -> tuple[str, dict[tuple[int, int], ast.AST]]:
    spec = importlib.util.find_spec(module)
    if spec is None or spec.origin is None:
        return "", {}
    with open(spec.origin) as fh:
        source = fh.read()
    return source, {
        (node.lineno, node.col_offset): node
        for node in ast.walk(ast.parse(source))
        if isinstance(node, (ast.BinOp, ast.AugAssign))
    }


def _text(site: str, side: str) -> str:
    module, line, col = site.rsplit(":", 2)
    source, nodes = _nodes(module)
    node = nodes.get((int(line), int(col)))
    if node is None:
        return "?"
    if isinstance(node, ast.AugAssign):
        term: ast.AST = node.value
    else:
        assert isinstance(node, ast.BinOp)
        term = node.left if side == "left" else node.right
    whole = " ".join((ast.get_source_segment(source, node) or "?").split())
    part = " ".join((ast.get_source_segment(source, term) or "?").split())
    return f"{part[:90]}    in: {whole[:140]}"


def main() -> None:
    prefix = sys.argv[1]
    only = sys.argv[2] if len(sys.argv) > 2 else ""
    total = _load(prefix)
    lines: list[tuple[str, int, int, str, str]] = []
    for site, count in total["reached"].items():
        if only not in site:
            continue
        module, line, col = site.rsplit(":", 2)
        for side in ("right", "left"):
            if total[f"{side}_idle"][site] == count:
                lines.append((module, int(line), int(col), side, site))
    for module, line, _, side, site in sorted(lines):
        print(
            f"IDLE {side.upper():5} {module.rsplit('.', 1)[-1]}:{line}"
            f"  x{total['reached'][site]}  {_text(site, side)}"
        )
    print(f"{len(total['reached'])} sites reached, {len(lines)} idle terms")


if __name__ == "__main__":
    main()
