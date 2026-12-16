"""Call graph, strongly connected components and dominator tree of one
module's top-level definitions.

usage: analyze.py <module path> [depth] [--runtime]

A `*` marks an entry: a name another `trilogy` module imports, or one no
definition calls. Each line is a definition (or a component, `+n` for its
other members), the lines its dominated subtree holds, and its line.
"""

from __future__ import annotations

import ast
import re
import subprocess
import symtable
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEF = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)


@dataclass
class Graph:
    src: str
    tree: ast.Module
    defs: dict[str, ast.stmt]
    edges: dict[str, set[str]]
    sizes: dict[str, int]
    comp_of: dict[str, str]
    csucc: dict[str, set[str]]
    members: dict[str, list[str]]
    # the edges a module import must load (annotations left out); equal to
    # `edges` unless the graph was built `runtime`
    loads: dict[str, set[str]]


def top_defs(tree: ast.Module) -> dict[str, ast.stmt]:
    out: dict[str, ast.stmt] = {}
    for st in tree.body:
        if isinstance(st, DEF):
            out[st.name] = st
        elif isinstance(st, ast.Assign):
            for t in st.targets:
                if isinstance(t, ast.Name):
                    out[t.id] = st
        elif isinstance(st, ast.AnnAssign) and isinstance(st.target, ast.Name):
            out[st.target.id] = st
    return out


def decorators(st: ast.stmt) -> list[ast.expr]:
    return st.decorator_list if isinstance(st, DEF) else []


def refs(node: ast.AST) -> set[str]:
    """Every name read under `node`, string forward references included."""
    names = set()
    for n in ast.walk(node):
        if isinstance(n, ast.Name):
            names.add(n.id)
        elif isinstance(n, ast.Constant) and isinstance(n.value, str):
            names.update(re.findall(r"[A-Za-z_]\w*", n.value))
    return names


def _module_scope_exprs(node: ast.AST) -> list[ast.expr]:
    """Annotations, decorators, defaults and bases: read in the enclosing scope."""
    out: list[ast.expr | None] = []
    for n in ast.walk(node):
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
            a = n.args
            out.append(n.returns)
            out.extend(
                arg.annotation
                for arg in [*a.posonlyargs, *a.args, *a.kwonlyargs, a.vararg, a.kwarg]
                if arg
            )
            out.extend([*n.decorator_list, *a.defaults, *a.kw_defaults])
        elif isinstance(n, ast.ClassDef):
            out.extend([*n.bases, *(k.value for k in n.keywords), *n.decorator_list])
        elif isinstance(n, ast.AnnAssign):
            out.append(n.annotation)
    return [e for e in out if e is not None]


def _scope_globals(table: symtable.SymbolTable) -> set[str]:
    """Module names a scope (and the scopes inside it) reads; locals never count."""
    out = {
        s.get_name() for s in table.get_symbols() if s.is_global() and s.is_referenced()
    }
    if table.get_type() == "class":
        # `X = X` in a class body reads the module's X: count every read
        out |= {
            s.get_name()
            for s in table.get_symbols()
            if s.is_referenced() and not s.is_parameter()
        }
    for child in table.get_children():
        out |= _scope_globals(child)
    return out


def scoped_refs(
    st: ast.stmt, tables: dict[tuple[str, int], symtable.SymbolTable]
) -> set[str]:
    table = tables.get((st.name, st.lineno)) if isinstance(st, DEF) else None
    if table is None:
        return refs(st)
    return _scope_globals(table) | {r for e in _module_scope_exprs(st) for r in refs(e)}


class _Unannotated(ast.NodeTransformer):
    """Drop annotations: under `from __future__ import annotations` they are
    strings nothing evaluates at import or call time."""

    def visit_FunctionDef(self, node: ast.FunctionDef) -> ast.AST:
        node.returns = None
        a = node.args
        for arg in [*a.posonlyargs, *a.args, *a.kwonlyargs, a.vararg, a.kwarg]:
            if arg:
                arg.annotation = None
        self.generic_visit(node)
        return node

    visit_AsyncFunctionDef = visit_FunctionDef  # type: ignore[assignment]

    def visit_AnnAssign(self, node: ast.AnnAssign) -> ast.AST:
        if node.value is None:
            return ast.Pass()
        return ast.Assign(targets=[node.target], value=node.value, lineno=node.lineno)


def runtime_refs(st: ast.stmt) -> set[str]:
    """Module names `st` reads when the module loads or its code runs."""
    import copy

    bare = ast.fix_missing_locations(_Unannotated().visit(copy.deepcopy(st)))
    names = {
        n.id
        for e in _module_scope_exprs(bare)
        for n in ast.walk(e)
        if isinstance(n, ast.Name)
    }
    if not isinstance(bare, DEF):
        return names | {n.id for n in ast.walk(bare) if isinstance(n, ast.Name)}
    table = symtable.symtable(ast.unparse(bare), "<def>", "exec").get_children()[0]
    return names | _scope_globals(table)


def module_name(path: Path) -> str:
    return ".".join(path.relative_to(ROOT).with_suffix("").parts)


def abs_module(file: Path, node: ast.ImportFrom) -> str | None:
    if not node.level:
        return node.module
    parts = module_name(file).split(".")
    return ".".join(
        parts[: len(parts) - node.level] + ([node.module] if node.module else [])
    )


def grep(pattern: str, *folders: str) -> list[str]:
    cmd = ["grep", "-rlE", pattern, "--include=*.py", *folders]
    return subprocess.run(
        cmd, cwd=ROOT, check=False, capture_output=True, text=True
    ).stdout.split()


def _aliases(fp: Path, tree: ast.Module, mod: str) -> set[str]:
    """Names a file binds the module itself to."""
    short = mod.rsplit(".", 1)[1]
    out = set()
    for n in ast.walk(tree):
        if (
            isinstance(n, ast.ImportFrom)
            and (src := abs_module(fp, n))
            and mod == f"{src}.{short}"
        ):
            out |= {a.asname or a.name for a in n.names if a.name == short}
        elif isinstance(n, ast.Import):
            out |= {a.asname or a.name for a in n.names if a.name == mod}
    return out


def _is_patch(n: ast.AST, aliases: set[str]) -> bool:
    return (
        isinstance(n, ast.Call)
        and isinstance(n.func, ast.Attribute)
        and n.func.attr == "setattr"
        and len(n.args) >= 2
        and isinstance(n.args[0], ast.Name)
        and n.args[0].id in aliases
        and isinstance(n.args[1], ast.Constant)
    )


def external_users(path: Path) -> dict[str, set[str]]:
    """name -> files that import it; `(attr)` and `(patch)` mark reads and
    setattr patches through a module alias, which need a hand."""
    mod = module_name(path)
    out: dict[str, set[str]] = defaultdict(set)
    for f in grep(rf"{mod.rsplit('.', 1)[1]}\b", "trilogy", "tests", "local_scripts"):
        fp = ROOT / f
        if fp == path:
            continue
        tree = ast.parse(fp.read_text(encoding="utf-8-sig"))
        for n in ast.walk(tree):
            if isinstance(n, ast.ImportFrom) and abs_module(fp, n) == mod:
                for a in n.names:
                    out[a.name].add(f)
        aliases = _aliases(fp, tree, mod)
        for n in ast.walk(tree):
            if (
                isinstance(n, ast.Attribute)
                and isinstance(n.value, ast.Name)
                and n.value.id in aliases
            ):
                out[n.attr].add(f + " (attr)")
            if _is_patch(n, aliases):
                out[n.args[1].value].add(f + " (patch)")
    return out


def _strong(
    v: str, edges: dict[str, set[str]], state: dict, res: list[list[str]]
) -> None:
    index, low, stack, on = state["index"], state["low"], state["stack"], state["on"]
    index[v] = low[v] = len(index)
    stack.append(v)
    on.add(v)
    for w in edges[v]:
        if w not in index:
            _strong(w, edges, state, res)
            low[v] = min(low[v], low[w])
        elif w in on:
            low[v] = min(low[v], index[w])
    if low[v] == index[v]:
        comp = []
        while (w := stack.pop()) != v:
            on.discard(w)
            comp.append(w)
        on.discard(v)
        res.append([*comp, v])


def sccs(nodes: list[str], edges: dict[str, set[str]]) -> list[list[str]]:
    sys.setrecursionlimit(100000)
    state: dict = {"index": {}, "low": {}, "stack": [], "on": set()}
    res: list[list[str]] = []
    for v in nodes:
        if v not in state["index"]:
            _strong(v, edges, state, res)
    return res


def _postorder(root: str, succ: dict[str, set[str]]) -> list[str]:
    order: list[str] = []
    seen = {root}
    stack = [(root, iter(sorted(succ.get(root, ()))))]
    while stack:
        node, it = stack[-1]
        nxt = next((w for w in it if w not in seen), None)
        if nxt is None:
            stack.pop()
            order.append(node)
        else:
            seen.add(nxt)
            stack.append((nxt, iter(sorted(succ.get(nxt, ())))))
    return order


def _intersect(a: str, b: str, idom: dict[str, str], pos: dict[str, int]) -> str:
    while a != b:
        while pos[a] > pos[b]:
            a = idom[a]
        while pos[b] > pos[a]:
            b = idom[b]
    return a


def dominators(root: str, succ: dict[str, set[str]]) -> dict[str, str]:
    """Immediate dominators (Cooper, Harvey and Kennedy's iteration)."""
    rpo = list(reversed(_postorder(root, succ)))
    pos = {v: i for i, v in enumerate(rpo)}
    preds: dict[str, set[str]] = defaultdict(set)
    for v in rpo:
        for w in succ.get(v, ()):
            preds[w].add(v)
    idom = {root: root}
    changed = True
    while changed:
        changed = False
        for v in rpo[1:]:
            ps = [p for p in preds[v] if p in idom]
            new = ps[0]
            for p in ps[1:]:
                new = _intersect(p, new, idom, pos)
            if idom.get(v) != new:
                idom[v] = new
                changed = True
    return idom


def condensed(path: Path, runtime: bool = False) -> Graph:
    """The module's call graph. `runtime` builds its components from the
    edges a load needs alone (`loads`), for a module whose annotations are
    never evaluated: an annotation-only read becomes a TYPE_CHECKING import."""
    src = path.read_text()
    tree = ast.parse(src)
    defs = top_defs(tree)
    tables = {
        (c.get_name(), c.get_lineno()): c
        for c in symtable.symtable(src, str(path), "exec").get_children()
    }
    edges = {
        name: {r for r in scoped_refs(st, tables) if r in defs and r != name}
        for name, st in defs.items()
    }
    loads = (
        {
            name: {r for r in runtime_refs(st) if r in defs and r != name}
            for name, st in defs.items()
        }
        if runtime
        else edges
    )
    by_stmt: dict[int, list[str]] = defaultdict(list)
    for name, st in defs.items():
        by_stmt[id(st)].append(name)
    for names in by_stmt.values():
        for n in names:
            edges[n] |= set(names) - {n}
            loads[n] |= set(names) - {n}
    sizes = {
        n: st.end_lineno - st.lineno + 1 + len(decorators(st)) for n, st in defs.items()
    }
    comp_of = {}
    for comp in sccs(list(defs), loads):
        key = min(comp, key=lambda n: defs[n].lineno)
        comp_of |= dict.fromkeys(comp, key)
    csucc: dict[str, set[str]] = defaultdict(set)
    members: dict[str, list[str]] = defaultdict(list)
    for n in defs:
        members[comp_of[n]].append(n)
        csucc[comp_of[n]] |= {comp_of[m] for m in edges[n]} - {comp_of[n]}
    return Graph(src, tree, defs, edges, sizes, comp_of, csucc, members, loads)


def dominator_tree(
    g: Graph, ext: dict[str, set[str]]
) -> tuple[dict[str, list[str]], set[str]]:
    """Children of each component under a virtual root over the module's entries."""
    entries = {
        g.comp_of[n]
        for n, fs in ext.items()
        if n in g.comp_of and any(f.startswith("trilogy/") and "(" not in f for f in fs)
    }
    called = {m for s in g.csucc.values() for m in s}
    entries |= {c for c in g.members if c not in called}
    idom = dominators("<ROOT>", {**g.csucc, "<ROOT>": entries})
    children: dict[str, list[str]] = defaultdict(list)
    for v, d in idom.items():
        if v != d:
            children[d].append(v)
    return children, entries


def subtree_size(v: str, g: Graph, children: dict[str, list[str]]) -> int:
    own = sum(g.sizes[m] for m in g.members.get(v, []))
    return own + sum(subtree_size(c, g, children) for c in children[v])


def show(
    v: str,
    depth: int,
    indent: int,
    g: Graph,
    children: dict[str, list[str]],
    entries: set[str],
) -> None:
    for k in sorted(children[v], key=lambda c: -subtree_size(c, g, children)):
        size = subtree_size(k, g, children)
        more = f"+{len(g.members[k]) - 1}" if len(g.members[k]) > 1 else ""
        print(
            f"{'  ' * indent}{'*' if k in entries else ' '}{k} [{size}] {more} L{g.defs[k].lineno}"
        )
        if depth > 1 and size >= 60:
            show(k, depth - 1, indent + 1, g, children, entries)


def main() -> None:
    path = ROOT / sys.argv[1]
    depth = int(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2].isdigit() else 3
    g = condensed(path, "--runtime" in sys.argv)
    ext = external_users(path)
    children, entries = dominator_tree(g, ext)
    print(f"{path.name}: {len(g.src.splitlines())} lines, {len(g.defs)} defs")
    for c, ms in g.members.items():
        if len(ms) > 1:
            print(f"  component {c}: {sorted(ms)}")
    for n in sorted(ext):
        print(
            f"  used outside: {n if n in g.defs else '(imported) ' + n}: {sorted(ext[n])[:4]}"
        )
    show("<ROOT>", depth, 0, g, children, entries)


if __name__ == "__main__":
    main()
