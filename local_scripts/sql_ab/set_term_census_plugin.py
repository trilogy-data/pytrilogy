"""pytest plugin: which set terms of the planner ever change a result.

    SET_TERMS=/tmp/terms PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p set_term_census_plugin tests ...
    python local_scripts/sql_ab/set_term_census.py /tmp/terms

The decision census counts boolean clauses. A rule written as set algebra
(`absent_spans(group) | witness_spans(group)`, `held - own - parent_reads`)
has none, so a term of one that never adds, removes or restricts anything is
invisible to it. The modules named by `SET_TERM_MODULES` (default: the
audit's scope) are rewritten as they are imported, and every `|`, `-` and `&`
between two sets, and every `|=`, `-=` and `&=` onto one, is counted:

- `a | b`: `b` is idle when the result is `a`, `a` when it is `b`;
- `a - b`: `b` is idle when the result is `a`;
- `a & b`: `b` is idle when the result is `a`, `a` when it is `b`;
- `a |= b`, `a -= b`, `a &= b`: `b` is idle when `a` is unchanged.

A term idle at every evaluation is a candidate, never a verdict: ablate it
and run the gates. Each worker writes `<SET_TERMS>.<worker>.json`.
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
from typing import Any

DEFAULT_MODULES = (
    "trilogy.core.processing",
    "trilogy.core.optimizations",
    "trilogy.core.optimization",
    "trilogy.core.query_processor",
    "trilogy.core.models.keyspace",
    "trilogy.core.models.build_environment",
)
_OPS: dict[type, str] = {ast.BitOr: "|", ast.Sub: "-", ast.BitAnd: "&"}

_out = os.environ.get("SET_TERMS")
_modules = tuple(m for m in os.environ.get("SET_TERM_MODULES", "").split(",") if m) or (
    DEFAULT_MODULES
)

# site -> evaluations with a set on both sides
reached: Counter[str] = Counter()
# site -> evaluations the left / right term changed nothing in
left_idle: Counter[str] = Counter()
right_idle: Counter[str] = Counter()

_SETS = (set, frozenset)


def _binop(site: str, op: str, left: Any, right: Any) -> Any:
    if op == "|":
        result = left | right
    elif op == "-":
        result = left - right
    else:
        result = left & right
    if isinstance(left, _SETS) and isinstance(right, _SETS):
        reached[site] += 1
        if result == left:
            right_idle[site] += 1
        if op != "-" and result == right:
            left_idle[site] += 1
    return result


def _aug(site: str, op: str, target: Any, value: Any) -> Any:
    if isinstance(target, _SETS) and isinstance(value, _SETS):
        reached[site] += 1
        if (
            (op == "|" and value <= target)
            or (op == "-" and not (value & target))
            or (op == "&" and target <= value)
        ):
            right_idle[site] += 1
    return value


def _as_load(target: ast.expr) -> ast.expr | None:
    """`target` read rather than written; None where reading it twice is not
    plainly the same value."""
    if isinstance(target, ast.Name):
        return ast.Name(id=target.id, ctx=ast.Load())
    if isinstance(target, ast.Attribute) and isinstance(target.value, ast.Name):
        return ast.Attribute(value=target.value, attr=target.attr, ctx=ast.Load())
    return None


class _Rewrite(ast.NodeTransformer):
    def __init__(self, module: str) -> None:
        self.module = module

    def _site(self, node: ast.AST) -> str:
        return f"{self.module}:{node.lineno}:{node.col_offset}"  # type: ignore[attr-defined]

    def _call(self, name: str, *args: ast.expr) -> ast.Call:
        return ast.Call(
            func=ast.Attribute(
                value=ast.Name(id="__set_term_census__", ctx=ast.Load()),
                attr=name,
                ctx=ast.Load(),
            ),
            args=list(args),
            keywords=[],
        )

    def visit_BinOp(self, node: ast.BinOp) -> ast.AST:
        site = self._site(node)
        self.generic_visit(node)
        op = _OPS.get(type(node.op))
        if op is None:
            return node
        return ast.copy_location(
            self._call(
                "_binop", ast.Constant(site), ast.Constant(op), node.left, node.right
            ),
            node,
        )

    def visit_AugAssign(self, node: ast.AugAssign) -> ast.AST:
        site = self._site(node)
        self.generic_visit(node)
        op = _OPS.get(type(node.op))
        read = _as_load(node.target)
        if op is None or read is None:
            return node
        node.value = ast.copy_location(
            self._call("_aug", ast.Constant(site), ast.Constant(op), read, node.value),
            node.value,
        )
        return node

    def visit_AnnAssign(self, node: ast.AnnAssign) -> ast.AST:
        # an annotation's `|` is a type union
        if node.value is not None:
            node.value = self.visit(node.value)
        return node

    def visit_arg(self, node: ast.arg) -> ast.AST:
        return node

    def _function(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> ast.AST:
        node.args.defaults = [self.visit(d) for d in node.args.defaults]
        node.args.kw_defaults = [
            self.visit(d) if d is not None else None for d in node.args.kw_defaults
        ]
        node.body = [self.visit(n) for n in node.body]
        return node

    visit_FunctionDef = _function  # type: ignore[assignment]
    visit_AsyncFunctionDef = _function  # type: ignore[assignment]


class _Loader(importlib.machinery.SourceFileLoader):
    def source_to_code(self, data, path, *, _optimize=-1):  # type: ignore[override]
        source = data.decode() if isinstance(data, bytes) else str(data)
        tree = _Rewrite(self.name).visit(ast.parse(source, filename=path))
        ast.fix_missing_locations(tree)
        return compile(tree, path, "exec", dont_inherit=True, optimize=_optimize)

    def get_code(self, fullname):  # type: ignore[override]
        # never read or write the uninstrumented bytecode cache
        return self.source_to_code(self.get_data(self.path), self.path)

    def exec_module(self, module) -> None:
        module.__dict__["__set_term_census__"] = sys.modules[__name__]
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
            {"reached": reached, "left_idle": left_idle, "right_idle": right_idle}, fh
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
