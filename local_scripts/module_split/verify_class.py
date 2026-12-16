"""Check a class split (`class_split.py`) is a pure move.

usage: verify_class.py <git ref> <module:Class> <package> [<old module> <new module>...]

Two checks:
- every method of the class at <ref> is AST-identical to exactly one method of
  the new class's layers (the class and its bases in the named modules);
- every subclass of the class (found by importing every module of
  <package>, at <ref> and now) resolves every attribute to the same thing: an
  AST-identical function, or an equal value (repr with addresses dropped).
"""

from __future__ import annotations

import ast
import json
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

PROBE = r"""
import ast, importlib, inspect, json, pkgutil, re, sys, textwrap
target, package = sys.argv[1], sys.argv[2]
for m in pkgutil.walk_packages(importlib.import_module(package).__path__, package + "."):
    try:
        importlib.import_module(m.name)
    except Exception:
        pass
mod, name = target.split(":")
root = getattr(importlib.import_module(mod), name)
KEEP = {"__init__", "__init_subclass__", "__call__", "__eq__", "__hash__", "__repr__"}

def described(v):
    f = v.__func__ if isinstance(v, (staticmethod, classmethod)) else v
    f = f.fget if isinstance(f, property) else f
    if inspect.isfunction(f):
        try:
            return type(v).__name__ + ":" + ast.dump(ast.parse(textwrap.dedent(inspect.getsource(f))).body[0])
        except (OSError, TypeError):
            return "function:" + f.__qualname__
    if isinstance(v, (set, frozenset)):
        return type(v).__name__ + repr(sorted(map(repr, v)))
    return re.sub(r"( at 0x| memory:)[0-9a-f]+", "", repr(v))

def walk(c, seen):
    if c not in seen:
        seen.append(c)
        for s in c.__subclasses__():
            walk(s, seen)
    return seen

out = {}
for c in walk(root, []):
    if c.__module__.startswith(package) and root in c.__mro__:
        names = {n for n in dir(c) if not n.startswith("__") or n in KEEP}
        res = {}
        for n in sorted(names):
            v = next((vars(k)[n] for k in c.__mro__ if n in vars(k)), None)
            res[n] = described(v)
        out[c.__module__ + ":" + c.__qualname__] = res
print(json.dumps(out))
"""


def probe(cwd: Path, target: str, package: str) -> dict[str, dict[str, str]]:
    run = subprocess.run(
        [sys.executable, "-c", PROBE, target, package],
        cwd=cwd,
        env={"PYTHONPATH": str(cwd), "PATH": "/usr/bin:/bin"},
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(run.stdout)


def method_dumps(sources: list[str], names: set[str] | None) -> Counter[str]:
    out: Counter[str] = Counter()
    for src in sources:
        for st in ast.parse(src).body:
            if isinstance(st, ast.ClassDef) and (names is None or st.name in names):
                out.update(
                    ast.dump(m) for m in st.body if isinstance(m, ast.FunctionDef)
                )
    return out


def main() -> None:
    ref, target, package, *files = sys.argv[1:]
    mod, cls = target.split(":")
    old_path = mod.replace(".", "/") + ".py"
    old_src = subprocess.run(
        ["git", "show", f"{ref}:{old_path}"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    before = method_dumps([old_src], {cls})
    new_srcs = [(ROOT / f).read_text() for f in files]
    after = method_dumps(new_srcs, None)
    missing = before - after
    print(f"methods: {sum(before.values())} before, {len(missing)} missing")
    for d in missing:
        print("  MISSING", d[:120])
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run(
            ["git", "worktree", "add", "--detach", tmp, ref],
            cwd=ROOT,
            check=True,
            capture_output=True,
        )
        try:
            old = probe(Path(tmp), target, package)
        finally:
            subprocess.run(
                ["git", "worktree", "remove", "--force", tmp], cwd=ROOT, check=True
            )
    new = probe(ROOT, target, package)
    bad = 0
    for c in sorted(old.keys() | new.keys()):
        a, b = old.get(c), new.get(c)
        if a is None or b is None:
            print(f"  class {c} only {'now' if a is None else 'before'}")
            bad += 1
            continue
        for n in sorted(a.keys() | b.keys()):
            if a.get(n) != b.get(n):
                print(f"  {c}.{n} differs")
                bad += 1
    print(f"classes: {len(old)} resolved, {bad} differences")
    if missing or bad:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
