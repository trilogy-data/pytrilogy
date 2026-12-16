# Module split

Splits one module into owned modules as a pure move: every top-level
definition lands, byte for byte, in exactly one new module. Used for seams 161
to 184 of `docs/query_gen_simplification_audit_2026_10.md`; `plans/` holds
each seam's plan.

```bash
# the call graph's dominator tree: what each definition owns
.venv/bin/python local_scripts/module_split/analyze.py trilogy/core/processing/join_order.py 4
# one definition's callers inside its module
.venv/bin/python local_scripts/module_split/callers.py trilogy/core/processing/join_order.py _equated_lead
# check a plan (module sizes, the imports between them, cycles), then apply it
.venv/bin/python local_scripts/module_split/apply.py local_scripts/module_split/plans/join_order.py --dry
.venv/bin/python local_scripts/module_split/apply.py local_scripts/module_split/plans/join_order.py
# every definition AST-identical in exactly one module
.venv/bin/python local_scripts/module_split/verify.py HEAD trilogy/core/processing/join_order.py trilogy/core/processing/join_{order,typing,narrowing,preservation}.py
```

How it draws the boundaries:

- The call graph comes from `symtable`, so a local variable or a field that
  shares a definition's name is never an edge. Names in annotations, defaults,
  decorators and bases count.
- A strongly connected component (a recursion) never splits.
- The dominator tree is rooted at the names other `trilogy` modules import
  and the ones nothing calls. A plan names each new module's heads, and a
  module takes everything its heads dominate. A shared read must be named
  where it goes, below every module that reads it.
- `apply.py` refuses a plan whose modules would import each other in a
  cycle, and names the edges.

What it does not do, and you must:

- **Patches.** A `HAND` line is a `setattr` patch, or an attribute read
  through a module alias, in a test or script. A patch must name every
  module that now calls the name (the line lists them). A patch whose
  module is passed in as a value or bound by a loop is not listed: run the
  suite. A census plugin that rebinds a name in a list of modules needs the
  new modules added.
- **Prose.** Comments and docs that say `module.name` need the new module.
