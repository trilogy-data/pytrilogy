"""Split one module into owned modules, as a pure move.

usage: apply.py <plan.py> [--dry]

A plan defines MODULE (repo-relative path), optionally RUNTIME (the module
reads every annotation lazily: a name only an annotation reads is imported
under TYPE_CHECKING and makes no cycle), and GROUPS: a list of
(module stem, docstring, [head names]). A stem may name a subfolder
(`v4_helper/front_build`). Each group takes its heads and every definition its
heads dominate in the condensed call graph, unless another group names it.
What no group takes stays in MODULE. A strongly connected component never
splits, and a plan whose modules would import each other in a cycle is refused.

The new modules get MODULE's imports (unused ones dropped) and import each
other's names; every importer is rewritten to import a name from the module
that defines it (relative and in-function imports included; names in
`__all__` stay importable from MODULE). `HAND` lines list the attribute reads
and `setattr` patches through a module alias, with the modules that now call
each name: a patch must name those.
"""

from __future__ import annotations

import ast
import re
import runpy
import subprocess
import sys
import textwrap
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import itertools

from analyze import (
    DEF,
    ROOT,
    Graph,
    abs_module,
    condensed,
    decorators,
    dominator_tree,
    external_users,
    grep,
    module_name,
    refs,
)

PY = sys.executable


def run(*args: str) -> str:
    return subprocess.run(
        [PY, "-m", *args], cwd=ROOT, check=False, capture_output=True, text=True
    ).stdout


def stmt_span(lines: list[str], st: ast.stmt) -> tuple[int, int]:
    """A definition's lines, with its decorators and the comments above it."""
    start = min([st.lineno, *(d.lineno for d in decorators(st))])
    while start > 1 and lines[start - 2].lstrip().startswith("#"):
        start -= 1
    return start, st.end_lineno or st.lineno


def assign(plan: dict, g: Graph, children: dict[str, list[str]]) -> dict[str, str]:
    explicit: dict[str, str] = {}
    for stem, _doc, heads in plan["GROUPS"]:
        for h in heads:
            if h not in g.defs or h in explicit:
                raise SystemExit(f"head {h} unknown or named twice")
            explicit[h] = stem
    owner: dict[str, str] = {}
    for stem, _doc, heads in plan["GROUPS"]:
        stack = [g.comp_of[h] for h in heads]
        while stack:
            c = stack.pop()
            for m in g.members[c]:
                if explicit.get(m, stem) == stem:
                    owner.setdefault(m, stem)
            stack.extend(
                k
                for k in children[c]
                if all(explicit.get(m, stem) == stem for m in g.members[k])
            )
    for c, ms in g.members.items():
        if len({owner.get(m) for m in ms}) > 1:
            raise SystemExit(f"component {c} would split")
    return owner


def header(tree: ast.Module, lines: list[str]) -> tuple[str, str]:
    """The module's imports and its TYPE_CHECKING blocks, as text."""
    plain, guarded = [], []
    docstring = tree.body[0] if ast.get_docstring(tree) else None
    for st in tree.body:
        text = "\n".join(lines[st.lineno - 1 : st.end_lineno])
        if isinstance(st, (ast.Import, ast.ImportFrom)):
            plain.append(text)
        elif isinstance(st, ast.If) and "TYPE_CHECKING" in ast.unparse(st.test):
            guarded.append(text)
        elif (
            not isinstance(st, (*DEF, ast.Assign, ast.AnnAssign, ast.Expr))
            and st is not docstring
        ):
            raise SystemExit(f"cannot place statement: {ast.unparse(st)[:80]}")
    return "\n".join(plain), "\n".join(guarded)


def tail_statements(tree: ast.Module) -> list[ast.Expr]:
    """Module-level calls after the definitions (a registry filled once its
    classes exist): they stay at the end of MODULE."""
    doc = tree.body[0] if ast.get_docstring(tree) else None
    return [st for st in tree.body if isinstance(st, ast.Expr) and st is not doc]


def module_deps(
    g: Graph, home: dict[str, str], edges: dict[str, set[str]] | None = None
) -> dict[str, dict[str, set[str]]]:
    deps: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for n in g.defs:
        for m in (g.edges if edges is None else edges)[n]:
            if home[m] != home[n]:
                deps[home[n]][home[m]].add(m)
    return deps


def visit(
    s: str, deps: dict[str, dict[str, set[str]]], done: set[str], trail: list[str]
) -> None:
    if s in trail:
        cyc = [*trail[trail.index(s) :], s]
        why = [
            f"{a} -> {b} via {sorted(deps[a][b])[:6]}"
            for a, b in itertools.pairwise(cyc)
        ]
        raise SystemExit("module cycle:\n  " + "\n  ".join(why))
    if s in done:
        return
    for t in deps[s]:
        visit(t, deps, done, [*trail, s])
    done.add(s)


def refuse_cycles(stems: list[str], deps: dict[str, dict[str, set[str]]]) -> None:
    done: set[str] = set()
    for s in stems:
        visit(s, deps, done, [])


def module_text(
    doc: str | None,
    plain: str,
    guarded: str,
    sibling_imports: list[str],
    body: list[str],
) -> str:
    parts = [
        f'"""{doc}"""\n' if doc else "",
        plain,
        *sibling_imports,
        "",
        guarded,
        "",
        "\n\n\n".join(body),
    ]
    return "\n".join(parts).rstrip() + "\n"


def tidy(paths: list[str]) -> None:
    """Drop unused imports, re-wrap single-name parenthesized imports and long
    one-line docstrings, and refuse a module that reads a name it lacks."""
    run("ruff", "check", "--select", "F401,I", "--fix", "-q", *paths)
    for p in map(Path, paths):
        s = re.sub(
            r"(from [\w.]+ import \((?:\s+[\w ]+,)*\s+[\w ]+),(\s*\))",
            r"\1\2",
            p.read_text(),
        )
        head, _, rest = s.partition("\n")
        if head.startswith('"""') and head.endswith('"""') and len(head) > 79:
            s = '"""' + textwrap.fill(head[3:-3], 76) + '"""\n' + rest
        p.write_text(s)
    run("ruff", "check", "--select", "TC005,F401,I", "--fix", "-q", *paths)
    run("black", "-q", *paths)
    undefined = run("ruff", "check", "--select", "F821,F811", "-q", *paths)
    if undefined.strip():
        raise SystemExit("undefined names:\n" + undefined)


def report_hands(ext: dict[str, set[str]], g: Graph, home: dict[str, str]) -> None:
    for n, fs in sorted(ext.items()):
        callers = sorted(
            {home[m] for m in g.defs if n in g.edges[m] or n in refs(g.defs[m])}
        )
        for f in sorted(f for f in fs if "(" in f):
            print(
                f"  HAND {f}: {n} defined in {home.get(n, 'an import')}; called from {callers}"
            )


def build(plan_path: str, dry: bool) -> None:
    plan = runpy.run_path(plan_path)
    path = ROOT / plan["MODULE"]
    pkg = module_name(path).rsplit(".", 1)[0]
    g = condensed(path, plan.get("RUNTIME", False))
    ext = external_users(path)
    children, _ = dominator_tree(g, ext)
    owner = assign(plan, g, children)
    stems = [path.stem] + [grp[0] for grp in plan["GROUPS"]]
    docs = {path.stem: ast.get_docstring(g.tree, clean=False)} | {
        grp[0]: grp[1] for grp in plan["GROUPS"]
    }
    home = {n: owner.get(n, path.stem) for n in g.defs}
    report_hands(ext, g, home)
    lines = g.src.splitlines()
    plain, guarded = header(g.tree, lines)
    deps = module_deps(g, home)
    loads = module_deps(g, home, g.loads)
    body: dict[str, list[str]] = defaultdict(list)
    for st in dict.fromkeys(g.defs.values()):
        a, b = stmt_span(lines, st)
        body[next(home[n] for n, s in g.defs.items() if s is st)].append(
            "\n".join(lines[a - 1 : b])
        )
    for st in tail_statements(g.tree):
        a, b = stmt_span(lines, st)
        body[path.stem].append("\n".join(lines[a - 1 : b]))
        for n in refs(st) & set(g.defs):
            if home[n] != path.stem:
                deps[path.stem][home[n]].add(n)
                loads[path.stem][home[n]].add(n)
    refuse_cycles(stems, loads)
    relative = "\nfrom ." in "\n" + plain
    files = {}
    for s in stems:
        imports, typing_only = [], []
        for t, names in sorted(deps[s].items()):
            source = f"{'.' if relative and '/' not in t + s else pkg + '.'}{t.replace('/', '.')}"
            if run_names := names & loads[s][t]:
                imports.append(f"from {source} import {', '.join(sorted(run_names))}")
            if rest := names - loads[s][t]:
                typing_only.append(
                    f"    from {source} import {', '.join(sorted(rest))}"
                )
        own_guarded = guarded
        if typing_only:
            imports.append("from typing import TYPE_CHECKING")
            own_guarded += "\nif TYPE_CHECKING:\n" + "\n".join(typing_only)
        files[s] = module_text(docs[s], plain, own_guarded, imports, body[s])
        print(f"  {s}: {len(body[s])} definitions, imports {sorted(deps[s])}")
    if dry:
        return
    written = []
    for s, text in files.items():
        p = path.parent / f"{s}.py"
        if s != path.stem and p.exists():
            raise SystemExit(f"{p} exists")
        p.write_text(text)
        written.append(str(p))
    tidy(written)
    rewrite_importers(path, home, g.tree)
    for p in written:
        print(
            f"  {Path(p).relative_to(ROOT)}: {len(Path(p).read_text().splitlines())} lines"
        )


def import_sources(tree: ast.Module, path: Path) -> dict[str, str]:
    """name -> the module the split module imported it from, made absolute."""
    return {
        a.asname or a.name: source
        for st in ast.walk(tree)
        if isinstance(st, ast.ImportFrom) and (source := abs_module(path, st))
        for a in st.names
    }


def public_names(tree: ast.Module) -> set[str]:
    for st in tree.body:
        if (
            isinstance(st, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id == "__all__" for t in st.targets)
            and isinstance(st.value, (ast.List, ast.Tuple))
        ):
            return {
                e.value
                for e in st.value.elts
                if isinstance(e, ast.Constant) and isinstance(e.value, str)
            }
    return set()


def spell(module: str, file_pkg: str, level: int) -> str:
    """A relative importer keeps a relative import into its own package."""
    if level == 1 and module.startswith(file_pkg + "."):
        return "." + module[len(file_pkg) + 1 :]
    return module


def placed(
    name: str,
    mod: str,
    pkg: str,
    home: dict[str, str],
    reexp: dict[str, str],
    public: set[str],
) -> str:
    if (
        name in public
        and home.get(name, mod.rsplit(".", 1)[1]) == mod.rsplit(".", 1)[1]
    ):
        return mod
    if name in home:
        return f"{pkg}.{home[name].replace('/', '.')}"
    if name in reexp:
        return reexp[name]
    raise SystemExit(f"cannot place {name}")


def rewritten_import(
    n: ast.ImportFrom,
    line: str,
    fp: Path,
    mod: str,
    home: dict[str, str],
    tree: ast.Module,
    path: Path,
) -> list[str]:
    pkg = mod.rsplit(".", 1)[0]
    reexp, public = import_sources(tree, path), public_names(tree)
    by: dict[str, list[str]] = defaultdict(list)
    if any(a.name == "*" for a in n.names):
        for m in dict.fromkeys([mod, *(f"{pkg}.{h}" for h in home.values())]):
            by[m].append("*")
    for a in n.names:
        if a.name == "*":
            continue
        by[placed(a.name, mod, pkg, home, reexp, public)].append(
            a.name + (f" as {a.asname}" if a.asname else "")
        )
    indent = line[: len(line) - len(line.lstrip())]
    fpkg = module_name(fp).rsplit(".", 1)[0]
    new = [
        f"{indent}from {spell(m, fpkg, n.level)} import {', '.join(sorted(v))}"
        for m, v in sorted(by.items())
    ]
    if "#" in line:
        new[0] += "  " + line[line.index("#") :]
    return new


def rewrite_importers(path: Path, home: dict[str, str], tree: ast.Module) -> None:
    mod = module_name(path)
    ours = {path.parent / f"{h}.py" for h in home.values()} | {path}
    touched = []
    for f in grep(rf"{re.escape(path.stem)}\b", "trilogy", "tests", "local_scripts"):
        fp = ROOT / f
        if fp in ours:
            continue
        lines = fp.read_text(encoding="utf-8-sig").splitlines()
        edits = [
            (
                n.lineno,
                n.end_lineno,
                rewritten_import(n, lines[n.lineno - 1], fp, mod, home, tree, path),
            )
            for n in ast.walk(ast.parse("\n".join(lines)))
            if isinstance(n, ast.ImportFrom) and abs_module(fp, n) == mod
        ]
        for a, b, new in sorted(edits, reverse=True):
            lines[a - 1 : b] = new
        if edits:
            fp.write_text("\n".join(lines) + "\n")
            touched.append(f)
    if touched:
        run("ruff", "check", "--select", "I", "--fix", "-q", *touched)
        run("black", "-q", *touched)
    print("  importers rewritten:", touched)


if __name__ == "__main__":
    build(sys.argv[1], "--dry" in sys.argv)
