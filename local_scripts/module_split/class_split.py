"""Split one class into a linear chain of layer classes, as a pure move.

usage: class_split.py <plan.py> [--dry]

A plan defines MODULE (repo-relative path), CLASS, LAYERS: a list of
(module stem, layer class, docstring, [member names]) from the bottom up, and
optionally DECLARE: {layer class: [method names]}. `*attrs` names every
statement of the class body that is not a method. Each layer subclasses the
one below it; the bottom layer takes CLASS's bases and CLASS subclasses the
top one. What no layer names stays on CLASS.

A layer may call a method only a layer above it defines (a recursion across
layers): DECLARE names those, and the layer gets the method's signature in an
`if TYPE_CHECKING:` block, so it exists for mypy alone. Every member moves
byte for byte; `verify_class.py` checks that every class below CLASS's root
resolves every attribute to the same definition as before.

A layer's module gets MODULE's imports (unused ones dropped) and is created if
its stem does not exist; an existing one (a `apply.py` split of MODULE's
top-level names, say) gets the class appended.
"""

from __future__ import annotations

import ast
import runpy
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from analyze import ROOT, abs_module, module_name
from apply import header, stmt_span, tidy

ATTRS = "*attrs"


def member_key(st: ast.stmt) -> str:
    return st.name if isinstance(st, (ast.FunctionDef, ast.AsyncFunctionDef)) else ATTRS


def class_parts(
    cls: ast.ClassDef, lines: list[str]
) -> tuple[list[tuple[str, int, int]], str]:
    """(member key, first line, last line) per body statement, and the docstring."""
    body = cls.body
    doc = ""
    if ast.get_docstring(cls):
        doc = "\n".join(lines[body[0].lineno - 1 : body[0].end_lineno])
        body = body[1:]
    return [(member_key(st), *stmt_span(lines, st)) for st in body], doc


def signature(fn: ast.FunctionDef, lines: list[str]) -> str:
    """A method's decorators and header, its body replaced by `...`, one
    indent deeper (it goes under `if TYPE_CHECKING:`)."""
    first = min([fn.lineno, *(d.lineno for d in fn.decorator_list)])
    head = lines[first - 1 : fn.body[0].lineno - 1]
    while not head[-1].rstrip().endswith(":"):
        head.pop()
    indent = " " * (fn.col_offset + 4)
    return "\n".join(["    " + h for h in head] + [indent + "    ..."])


def layer_text(
    name: str,
    base: str,
    doc: str,
    members: list[str],
    declared: list[str],
) -> str:
    parts = [f"class {name}({base}):" if base else f"class {name}:", f'    """{doc}"""']
    if declared:
        parts += ["", "    if TYPE_CHECKING:", "\n\n".join(declared)]
    for m in members:
        parts += ["", m]
    return "\n".join(parts) + "\n"


def drop_self_imports(text: str, own: str, path: Path) -> str:
    tree = ast.parse(text)
    lines = text.splitlines()
    for st in reversed(tree.body):
        if isinstance(st, ast.ImportFrom) and abs_module(path, st) == own:
            del lines[st.lineno - 1 : st.end_lineno]
    return "\n".join(lines)


def guarded_imports(text: str) -> list[str]:
    """The import lines under the TYPE_CHECKING blocks of a header."""
    out = []
    for st in ast.parse(text).body:
        if isinstance(st, ast.If):
            src = text.splitlines()
            out += [
                "\n".join(src[b.lineno - 1 : b.end_lineno]).strip() for b in st.body
            ]
    return out


def layer_module(
    path: Path, doc: str, plain: str, guarded: str, sibling: str, cls_text: str
) -> str:
    """The layer's module: its own text, if it has one, with MODULE's imports."""
    own = module_name(path)
    existing = path.read_text() if path.exists() else f'"""{doc}"""\n'
    tree = ast.parse(existing)
    lines = existing.splitlines()
    head_end = 0
    kept_guarded = []
    for st in tree.body:
        if isinstance(st, (ast.Import, ast.ImportFrom)) or (
            isinstance(st, ast.Expr) and st is tree.body[0]
        ):
            head_end = st.end_lineno or st.lineno
        elif isinstance(st, ast.If) and "TYPE_CHECKING" in ast.unparse(st.test):
            kept_guarded += guarded_imports(
                "\n".join(lines[st.lineno - 1 : st.end_lineno])
            )
            lines[st.lineno - 1 : st.end_lineno] = [""] * (
                (st.end_lineno or st.lineno) - st.lineno + 1
            )
            head_end = st.end_lineno or st.lineno
        else:
            break
    imports = drop_self_imports(plain + "\n" + sibling, own, path)
    under = dict.fromkeys(kept_guarded + guarded_imports(guarded))
    block = ["if TYPE_CHECKING:", *("    " + i for i in under)] if under else []
    text = "\n".join(
        [*lines[:head_end], imports, *block, *lines[head_end:], "", "", cls_text]
    )
    return drop_self_imports(text, own, path)


def build(plan_path: str, dry: bool) -> None:
    plan = runpy.run_path(plan_path)
    path = ROOT / plan["MODULE"]
    pkg = module_name(path).rsplit(".", 1)[0]
    src = path.read_text()
    lines = src.splitlines()
    tree = ast.parse(src)
    cls = next(
        st
        for st in tree.body
        if isinstance(st, ast.ClassDef) and st.name == plan["CLASS"]
    )
    parts, _ = class_parts(cls, lines)
    methods = {st.name: st for st in cls.body if isinstance(st, ast.FunctionDef)}
    named: dict[str, str] = {}
    for _stem, layer, _doc, members in plan["LAYERS"]:
        for m in members:
            if m in named or (m != ATTRS and m not in methods):
                raise SystemExit(f"member {m} unknown or named twice")
            named[m] = layer
    declare = plan.get("DECLARE", {})
    bases = ", ".join(ast.unparse(b) for b in cls.bases)
    plain, guarded = header(tree, lines)
    # a layer names CLASS in annotations; `tidy` drops what is unused
    plain += "\nfrom typing import TYPE_CHECKING"
    guarded += f"\nif TYPE_CHECKING:\n    from {module_name(path)} import {cls.name}"
    files: dict[Path, str] = {}
    below, below_stem = bases, None
    for stem, layer, doc, _members in plan["LAYERS"]:
        texts = [
            "\n".join(lines[a - 1 : b])
            for key, a, b in parts
            if named.get(key) == layer
        ]
        decl = [signature(methods[m], lines) for m in declare.get(layer, [])]
        sibling = f"from {pkg}.{below_stem} import {below}" if below_stem else ""
        target = path.parent / f"{stem}.py"
        files[target] = layer_module(
            target,
            doc,
            plain,
            guarded,
            sibling,
            layer_text(layer, below, doc, texts, decl),
        )
        print(f"  {stem}.{layer}({below}): {len(texts)} members, {len(decl)} declared")
        below, below_stem = layer, stem
    kept = [(a, b) for key, a, b in parts if key not in named]
    moved = [(a, b) for key, a, b in parts if key in named]
    out = list(lines)
    for a, b in sorted(moved, reverse=True):
        del out[a - 1 : b]
    if not out[cls.lineno - 1].rstrip().endswith(":"):
        raise SystemExit("the class header must be one line")
    out[cls.lineno - 1] = f"class {cls.name}({below}):"
    if not kept and not ast.get_docstring(cls):
        out.insert(cls.lineno, "    pass")
    import_at = next(
        st.end_lineno
        for st in reversed(tree.body)
        if isinstance(st, (ast.Import, ast.ImportFrom))
    )
    out.insert(import_at or 0, f"from {pkg}.{below_stem} import {below}")
    files[path] = "\n".join(out) + "\n"
    print(f"  {path.stem}.{cls.name}({below}): {len(kept)} members")
    if dry:
        return
    for p, text in files.items():
        p.write_text(text)
    tidy([str(p) for p in files])
    for p in files:
        print(f"  {p.relative_to(ROOT)}: {len(p.read_text().splitlines())} lines")


if __name__ == "__main__":
    build(sys.argv[1], "--dry" in sys.argv)
