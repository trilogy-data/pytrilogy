# Module split

Splits one module into owned modules as a pure move: every top-level
definition lands, byte for byte, in exactly one new module. Used for seams 161
to 227 of `docs/query_gen_simplification_audit_2026_10.md`; `plans/` holds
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

- **Cut by domain, into a subpackage.** A module that splits into several
  becomes a package of modules named for what they hold
  (`models/build/concept.py`, `models/build/conditions.py`), not a set of
  prefixed siblings (`build_concept.py`, `build_items.py`). Name each by the
  domain, then fix the runtime reads that cross it, so that each domain
  layers cleanly over the ones below it (seams 200 and 201).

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
- A plan's `RUNTIME = True` (for a module under `from __future__ import
  annotations`) builds the components from the edges a load needs: a name
  only an annotation reads is imported under `TYPE_CHECKING` and makes no
  cycle (`analyze.py --runtime` shows that graph). `execute.py` was one
  33-name component by every read and is one of 19 by runtime reads.
- A trailing module-level call (a registry filled once its classes exist)
  stays at the end of the module. A star import of the module becomes one
  per new module.

What it does not do, and you must:

- **Patches.** A `HAND` line is a `setattr` patch, or an attribute read
  through a module alias, in a test or script. A patch must name every
  module that now calls the name (the line lists them). A patch whose
  module is passed in as a value or bound by a loop is not listed: run the
  suite. A census plugin that rebinds a name in a list of modules needs the
  new modules added.
- **Prose.** Comments and docs that say `module.name` need the new module.
- **Per-module registrations.** A trailing call that reads `globals()`
  (`install_dataclass_deepcopy`) stays only in the residual module; each new
  module that defines what it registers needs its own (seam 212).
- **Other spellings of the module.** `apply.py` rewrites `from module import
  name`. A module imported as a value (`from trilogy.core.processing import
  functional_dependency as fd`), named in a string (a lazy-export table, a
  `patch("module.name")`) or in a test's list of forbidden imports is not
  rewritten: grep for the dotted path.
- **A module-level loop.** Only definitions, assignments and trailing calls
  are placed. Wrap a loop over a table in a function and call it at the end
  of the module that keeps the table (`functions/registry`, seam 220).
- **Another package.** A stem names a module beside `MODULE` or under it.
  To move a module and split it across packages (seams 221 to 224), `git mv`
  it to its new home and rewrite its importers first, split it there, then
  `git mv` each part that belongs elsewhere and rewrite its importers. Give
  `verify.py` the base ref's path and every final module.
- **Untracked files.** A split's new modules are untracked until you add
  them: `git add -A` before any `git clean` or checkout of the tree.
- **Pydantic.** Pydantic resolves a dataclass's string annotations in its
  own module's globals, so a name a module imports only under
  `TYPE_CHECKING` fails a `TypeAdapter` at its first use, not at import.
  Round-trip what the models serialize, and give the modules the names they
  name (`author/custom._share_model_names`, seam 212).

## One class

A module that is mostly one class (`dialect/base.py`, `nodes/merge_node.py`)
splits in two steps. `apply.py` first moves the top-level names beside the
layer that will read them; `class_split.py` then moves the class's members
into a linear chain of layer classes, each subclassing the one below, and the
class subclasses the top one.

```bash
.venv/bin/python local_scripts/module_split/apply.py local_scripts/module_split/plans/dialect_base.py
.venv/bin/python local_scripts/module_split/class_split.py local_scripts/module_split/plans/dialect_base_class.py
# every method moved once; every subclass resolves every attribute as before
.venv/bin/python local_scripts/module_split/verify_class.py HEAD trilogy.dialect.base:BaseDialect trilogy trilogy/dialect/base.py trilogy/dialect/base_{settings,catalog,expressions,concepts,membership,group_by,ctes,partitions}.py
```

- **The chain is ordered by the calls.** A layer calls only itself and the
  layers below it, so mypy sees every method it calls. A recursion across two
  layers (an expression renders a concept, a concept renders its
  expressions) names the upper layer's entry points in `DECLARE`; the lower
  layer gets their signatures under `if TYPE_CHECKING:`, so they exist for
  mypy alone.
- **The fields and `__init__` go in the bottom layer** when a lower layer
  reads them: mypy reads an attribute's type from where it is declared.
- **A layered class is not a pure move by AST alone.** The MRO grows, and
  `__init_subclass__` runs for each layer. `verify_class.py` imports every
  module of the package on both trees and checks that each subclass resolves
  each attribute to an AST-identical function or an equal value.
- **A layer that names the class** (an annotation, a `-> Factory`) gets it
  under `TYPE_CHECKING`. One that constructs the class cannot: keep the
  method on the class, or construct `type(self)` where no subclass exists
  (seam 191, its own commit, so the split verifies against it).
- **A layer that hands `self` to a module above the class** (the
  `Factory(self)` an environment builds, a helper typed for the whole
  class) keeps that method on the class and declares it (`DECLARE`) for
  the layers that call it (seam 215).
- **What cannot move:** a `singledispatchmethod`'s registrations (the
  decorator reads the dispatcher from the class body), and a name-mangled
  method and its callers.
- **A dataclass layers over its fields.** The fields must sit on the
  decorated class, so first move them, and the decorator, to a bottom
  dataclass of their own (`CTEFields`, seam 197, its own commit) and leave
  the class undecorated: it inherits the generated `__init__`, `__eq__`,
  `__repr__` and `__hash__` unchanged. Only do this for a class that
  defines none of those itself. The layers then go between the two.
  A `__post_init__` is the exception that bites: the generated `__init__`
  calls it only if the class holding the fields defines one, so give the
  fields class a hook for the layer's to override
  (`EnvironmentFields.__post_init__`, seam 215). `verify_class.py` resolves
  attributes and does not see a hook that is never called; construct one.
- **Patches on the class still work.** `patch.object(MergeNode, "x")` sets
  the attribute on the class, ahead of its layers.
