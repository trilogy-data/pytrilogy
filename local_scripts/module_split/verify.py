"""Every top-level definition of the base module is AST-identical in exactly
one of the given modules.

usage: verify.py <base ref> <module path> <module paths after the split...>
"""

import ast
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from analyze import ROOT, top_defs

ref, mod, *after = sys.argv[1:]
shown = subprocess.run(
    ["git", "show", f"{ref}:{mod}"],
    cwd=ROOT,
    capture_output=True,
    text=True,
    check=True,
)
before = top_defs(ast.parse(shown.stdout))
found: dict[str, list[tuple[str, ast.stmt]]] = {}
for p in after:
    for n, st in top_defs(ast.parse((ROOT / p).read_text())).items():
        found.setdefault(n, []).append((p, st))
bad = 0
for n, st in before.items():
    hits = found.get(n, [])
    if len(hits) != 1 or ast.dump(hits[0][1]) != ast.dump(st):
        print("MOVED BADLY", n, [h[0] for h in hits])
        bad += 1
print(
    f"{len(before)} definitions, {bad} not identical, new names {sorted(set(found) - set(before))}"
)
sys.exit(1 if bad else 0)
