"""pytest plugin: which boolean clauses of the planner ever decide anything.

    DECISIONS=/tmp/decisions PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p decision_census_plugin tests ...
    python local_scripts/sql_ab/decision_census.py /tmp/decisions

The modules named by `DECISION_MODULES` (default: the audit's scope) are
rewritten as they are imported. Every `and`/`or` operand, `if` test and
function return is counted:

- an operand that never short-circuits (`and`: never falsy when reached) is
  constant over the run;
- one that does is sampled: the rest of the expression is evaluated to see
  whether another operand would have decided the same (`DECISION_SAMPLES`
  times a site; an expression with a walrus or a mutating call is not);
- a test that is always true or always false has a dead arm;
- a function that always returns truthy, falsy or nothing is a constant.

A clause the census calls constant is a candidate, never a verdict: ablate
it and run the gates. Each worker writes `<DECISIONS>.<worker>.json`.
"""

from __future__ import annotations

import ast
import atexit
import importlib.abc
import importlib.machinery
import json
import os
import sys
from collections import Counter
from collections.abc import Callable
from typing import Any

DEFAULT_MODULES = (
    "trilogy.core.processing",
    "trilogy.core.optimizations",
    "trilogy.core.optimization",
    "trilogy.core.query_processor",
)
_MUTATORS = (
    ".add(",
    ".append(",
    ".pop(",
    ".update(",
    ".setdefault(",
    ".discard(",
    ".remove(",
    ".extend(",
    "next(",
    ".insert(",
    ".clear(",
)

_out = os.environ.get("DECISIONS")
_modules = tuple(m for m in os.environ.get("DECISION_MODULES", "").split(",") if m) or (
    DEFAULT_MODULES
)
_samples = int(os.environ.get("DECISION_SAMPLES", "25"))

# (site, operand) -> times it short-circuited the expression
shorted: Counter[str] = Counter()
# (site, operand) -> times it was reached
reached: Counter[str] = Counter()
# (site, operand) -> sampled short-circuits no other operand agreed with
sole: Counter[str] = Counter()
# (site, operand) -> sampled short-circuits
sampled: Counter[str] = Counter()
# site -> [false count, true count]
tests: dict[str, list[int]] = {}
# function site -> Counter of return kinds
returns: dict[str, Counter[str]] = {}


def _boolop(site: str, is_and: bool, eager: bool, thunks: list[Callable[[], Any]]):
    value: Any = None
    for index, thunk in enumerate(thunks):
        key = f"{site}#{index}"
        reached[key] += 1
        value = thunk()
        if bool(value) != is_and:
            shorted[key] += 1
            if eager and index < len(thunks) - 1 and sampled[key] < _samples:
                sampled[key] += 1
                if not _another_agrees(thunks[index + 1 :], is_and):
                    sole[key] += 1
            elif index == len(thunks) - 1 or not eager:
                sole[key] += 1
                sampled[key] += 1
            return value
    return value


def _another_agrees(rest: list[Callable[[], Any]], is_and: bool) -> bool:
    for thunk in rest:
        try:
            if bool(thunk()) != is_and:
                return True
        except Exception:
            # the short-circuit guarded this operand
            return False
    return False


def _test(site: str, value: Any) -> Any:
    tests.setdefault(site, [0, 0])[1 if value else 0] += 1
    return value


def _ret(site: str, value: Any) -> Any:
    kinds = returns.setdefault(site, Counter())
    if value is None:
        kinds["none"] += 1
    else:
        try:
            kinds["truthy" if value else "falsy"] += 1
        except Exception:
            kinds["truthy"] += 1
    return value


class _Rewrite(ast.NodeTransformer):
    def __init__(self, module: str, source: str) -> None:
        self.module = module
        self.source = source
        self.function: list[str] = []

    def _site(self, node: ast.AST) -> str:
        return f"{self.module}:{node.lineno}:{node.col_offset}"  # type: ignore[attr-defined]

    def _call(self, name: str, *args: ast.expr) -> ast.Call:
        return ast.Call(
            func=ast.Attribute(
                value=ast.Name(id="__decision_census__", ctx=ast.Load()),
                attr=name,
                ctx=ast.Load(),
            ),
            args=list(args),
            keywords=[],
        )

    def visit_BoolOp(self, node: ast.BoolOp) -> ast.AST:
        unsafe = any(
            isinstance(n, (ast.NamedExpr, ast.Await, ast.Yield, ast.YieldFrom))
            for n in ast.walk(node)
        )
        segment = ast.get_source_segment(self.source, node) or ""
        site = self._site(node)
        self.generic_visit(node)
        if unsafe:
            return node
        eager = not any(m in segment for m in _MUTATORS)
        thunks = [
            ast.Lambda(
                args=ast.arguments(
                    posonlyargs=[],
                    args=[],
                    kwonlyargs=[],
                    kw_defaults=[],
                    defaults=[],
                ),
                body=value,
            )
            for value in node.values
        ]
        return ast.copy_location(
            self._call(
                "_boolop",
                ast.Constant(site),
                ast.Constant(isinstance(node.op, ast.And)),
                ast.Constant(eager),
                ast.List(elts=thunks, ctx=ast.Load()),
            ),
            node,
        )

    def _wrap_test(self, test: ast.expr) -> ast.expr:
        site = self._site(test)
        visited = self.visit(test)
        return ast.copy_location(self._call("_test", ast.Constant(site), visited), test)

    def visit_If(self, node: ast.If) -> ast.AST:
        node.test = self._wrap_test(node.test)
        node.body = [self.visit(n) for n in node.body]
        node.orelse = [self.visit(n) for n in node.orelse]
        return node

    def visit_IfExp(self, node: ast.IfExp) -> ast.AST:
        node.test = self._wrap_test(node.test)
        node.body = self.visit(node.body)
        node.orelse = self.visit(node.orelse)
        return node

    def visit_comprehension(self, node: ast.comprehension) -> ast.AST:
        node.iter = self.visit(node.iter)
        node.ifs = [self._wrap_test(test) for test in node.ifs]
        return node

    def _function(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> ast.AST:
        is_generator = any(
            isinstance(n, (ast.Yield, ast.YieldFrom)) for n in ast.walk(node)
        )
        self.function.append("" if is_generator else f"{self._site(node)}:{node.name}")
        self.generic_visit(node)
        self.function.pop()
        return node

    visit_FunctionDef = _function  # type: ignore[assignment]
    visit_AsyncFunctionDef = _function  # type: ignore[assignment]

    def visit_Lambda(self, node: ast.Lambda) -> ast.AST:
        self.function.append("")
        self.generic_visit(node)
        self.function.pop()
        return node

    def visit_Return(self, node: ast.Return) -> ast.AST:
        self.generic_visit(node)
        if node.value is not None and self.function and self.function[-1]:
            node.value = ast.copy_location(
                self._call("_ret", ast.Constant(self.function[-1]), node.value),
                node.value,
            )
        return node


class _Loader(importlib.machinery.SourceFileLoader):
    def source_to_code(self, data, path, *, _optimize=-1):  # type: ignore[override]
        source = data.decode() if isinstance(data, bytes) else str(data)
        tree = ast.parse(source, filename=path)
        tree = _Rewrite(self.name, source).visit(tree)
        ast.fix_missing_locations(tree)
        return compile(tree, path, "exec", dont_inherit=True, optimize=_optimize)

    def get_code(self, fullname):  # type: ignore[override]
        # never read or write the uninstrumented bytecode cache
        return self.source_to_code(self.get_data(self.path), self.path)

    def exec_module(self, module) -> None:
        module.__dict__["__decision_census__"] = sys.modules[__name__]
        super().exec_module(module)


class _Finder(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        if not any(fullname == m or fullname.startswith(m + ".") for m in _modules):
            return None
        spec = importlib.machinery.PathFinder.find_spec(fullname, path, target)
        if spec is None or not isinstance(
            spec.loader, importlib.machinery.SourceFileLoader
        ):
            return spec
        spec.loader = _Loader(spec.loader.name, spec.loader.path)
        return spec


def _dump() -> None:
    if not _out:
        return
    worker = os.environ.get("PYTEST_XDIST_WORKER", "main")
    with open(f"{_out}.{worker}.json", "w") as fh:
        json.dump(
            {
                "reached": reached,
                "shorted": shorted,
                "sampled": sampled,
                "sole": sole,
                "tests": tests,
                "returns": returns,
            },
            fh,
        )


_finished = [0]


def pytest_runtest_teardown(item) -> None:
    # a killed worker never reaches atexit
    _finished[0] += 1
    if _finished[0] % 500 == 0:
        _dump()


if _out:
    sys.meta_path.insert(0, _Finder())
    atexit.register(_dump)
