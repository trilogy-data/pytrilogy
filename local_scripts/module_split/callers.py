"""Each top-level definition's callers within its module.

usage: callers.py <module path> [names...]
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from analyze import ROOT, condensed

g = condensed(ROOT / sys.argv[1])
for n in sys.argv[2:] or sorted(g.defs, key=lambda n: g.defs[n].lineno):
    callers = sorted(m for m in g.defs if n in g.edges[m])
    print(f"{n} (L{g.defs[n].lineno}, {g.sizes[n]} lines) <- {callers}")
