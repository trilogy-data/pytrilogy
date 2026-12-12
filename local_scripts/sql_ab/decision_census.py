"""Report a `decision_census_plugin` run: the clauses that decided nothing.

    python local_scripts/sql_ab/decision_census.py /tmp/decisions [module-substring] [--decisions]

`--decisions` leaves out what is rarely a decision: type and None guards, a
default (`x or []`), a trace switch, and a function that always returns a
truthy value.

Sums the per-worker files and prints, with its source text:

- CONSTANT   an `and`/`or` operand reached and never short-circuiting;
- RESTATED   one that short-circuited, with another operand agreeing in
             every sample taken;
- DEAD ARM   an `if` test, ternary or comprehension filter with one outcome;
- UNREACHED  an operand or test the run never evaluated;
- FIXED      a function returning one kind of value (truthy, falsy, None).
"""

from __future__ import annotations

import ast
import glob
import importlib.util
import json
import sys
from collections import Counter
from functools import cache


def _load(prefix: str) -> dict[str, dict]:
    total: dict[str, dict] = {
        "reached": Counter(),
        "shorted": Counter(),
        "sampled": Counter(),
        "sole": Counter(),
        "tests": {},
        "returns": {},
    }
    for path in glob.glob(f"{prefix}.*.json"):
        with open(path) as fh:
            data = json.load(fh)
        for name in ("reached", "shorted", "sampled", "sole"):
            total[name].update(data[name])
        for site, (false, true) in data["tests"].items():
            seen = total["tests"].setdefault(site, [0, 0])
            seen[0] += false
            seen[1] += true
        for site, kinds in data["returns"].items():
            total["returns"].setdefault(site, Counter()).update(kinds)
    return total


@cache
def _parsed(module: str) -> tuple[str, str, ast.Module]:
    spec = importlib.util.find_spec(module)
    assert spec is not None and spec.origin is not None
    with open(spec.origin) as fh:
        source = fh.read()
    return spec.origin, source, ast.parse(source)


@cache
def _nodes(module: str) -> dict[tuple[int, int], list[ast.AST]]:
    out: dict[tuple[int, int], list[ast.AST]] = {}
    for node in ast.walk(_parsed(module)[2]):
        if isinstance(node, (ast.expr, ast.stmt)):
            out.setdefault((node.lineno, node.col_offset), []).append(node)
    return out


def _text(node: ast.AST, module: str) -> str:
    text = ast.get_source_segment(_parsed(module)[1], node) or "?"
    return " ".join(text.split())[:160]


def _enclosing(module: str, line: int) -> str:
    name = "<module>"
    for node in ast.walk(_parsed(module)[2]):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and (
            node.lineno <= line <= (node.end_lineno or node.lineno)
        ):
            name = node.name
    return name


def _sites(
    module: str,
) -> tuple[list[tuple[str, ast.BoolOp]], list[tuple[str, ast.expr]]]:
    boolops: list[tuple[str, ast.BoolOp]] = []
    tests: list[tuple[str, ast.expr]] = []
    for node in ast.walk(_parsed(module)[2]):
        if isinstance(node, ast.BoolOp):
            boolops.append((f"{module}:{node.lineno}:{node.col_offset}", node))
        elif isinstance(node, (ast.If, ast.IfExp)):
            test = node.test
            tests.append((f"{module}:{test.lineno}:{test.col_offset}", test))
        elif isinstance(node, ast.comprehension):
            for test in node.ifs:
                tests.append((f"{module}:{test.lineno}:{test.col_offset}", test))
    return boolops, tests


_GUARDS = ("isinstance(", " is None", " is not None", "plan_trace.", "logger.")
_DEFAULTS = ("[]", "set()", "{}", "()", "frozenset()", '""', "None", "0")


def _is_guard(verdict: str, text: str) -> bool:
    if verdict.startswith("FIXED truthy"):
        return True
    body = text.split("] ", 1)[-1] if text.startswith(("and [", "or [")) else text
    return body in _DEFAULTS or any(g in body for g in _GUARDS)


def main() -> None:
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    decisions = "--decisions" in sys.argv
    data = _load(args[0])
    only = args[1] if len(args) > 1 else ""
    modules = sorted(
        {site.split(":")[0] for site in data["tests"]}
        | {site.split(":")[0] for site in data["reached"]}
    )
    rows: list[tuple[str, int, str, str]] = []
    for module in modules:
        if only not in module:
            continue
        boolops, tests = _sites(module)
        for site, node in boolops:
            if any(isinstance(n, ast.NamedExpr) for n in ast.walk(node)):
                continue
            glue = " and " if isinstance(node.op, ast.And) else " or "
            for index, value in enumerate(node.values):
                key = f"{site}#{index}"
                text = f"{glue.strip()} [{index}] {_text(value, module)}"
                hits = data["reached"].get(key, 0)
                if not hits:
                    rows.append((module, node.lineno, "UNREACHED", text))
                elif not data["shorted"].get(key, 0):
                    rows.append((module, node.lineno, f"CONSTANT x{hits}", text))
                elif data["sampled"].get(key, 0) and not data["sole"].get(key, 0):
                    n = data["shorted"][key]
                    rows.append((module, node.lineno, f"RESTATED x{n}", text))
        for site, test in tests:
            seen = data["tests"].get(site)
            text = _text(test, module)
            if seen is None:
                rows.append((module, test.lineno, "UNREACHED", f"if {text}"))
            elif not seen[0] or not seen[1]:
                verdict = "true" if seen[1] else "false"
                rows.append(
                    (
                        module,
                        test.lineno,
                        f"DEAD ARM always {verdict} x{sum(seen)}",
                        f"if {text}",
                    )
                )
        for site, kinds in data["returns"].items():
            mod, line, _, name = site.split(":")
            if mod != module or len(kinds) != 1:
                continue
            kind, n = next(iter(kinds.items()))
            rows.append((module, int(line), f"FIXED {kind} x{n}", f"def {name}"))
    if decisions:
        rows = [row for row in rows if not _is_guard(row[2], row[3])]
    for module, line, verdict, text in sorted(rows):
        print(f"{module}:{line} [{_enclosing(module, line)}] {verdict}: {text}")
    print(f"{len(rows)} sites", file=sys.stderr)


if __name__ == "__main__":
    main()
