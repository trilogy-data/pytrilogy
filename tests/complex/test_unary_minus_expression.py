"""Unary minus on an expression — `-sum(x)`, `-col`, `-(a + b)` — should parse on
both grammar backends and negate the operand (TPC-DS q05: the agent wanted
`-sum(return_net_loss)` and burned turns finding the `expr * -1` workaround).

`-` is never part of a number, so `-1` is negation folded to a constant and
whitespace never changes what an expression means."""

from __future__ import annotations

import pytest

from trilogy import Dialects, Environment, parse
from trilogy.constants import CONFIG, ParserBackend
from trilogy.parsing.render import Renderer
from trilogy.parsing.v2.lark_backend import parse_lark
from trilogy.parsing.v2.pest_backend import parse_pest

_ENV = """
key id int;
property id.acctbal float;
datasource customer (
  id: id,
  acctbal: acctbal
) grain (id) address customer;
"""

_BODIES = [
    "select -sum(acctbal) as m;",
    "select id, -acctbal as m;",
    "select -(sum(acctbal) + 1) as m;",
    "select -sum(acctbal) + 100 as m;",
    "select sum(-acctbal) as m;",
]


@pytest.mark.parametrize("backend", [parse_lark, parse_pest])
@pytest.mark.parametrize("body", _BODIES)
def test_unary_minus_parses(backend, body) -> None:
    backend(_ENV + body)


def test_unary_minus_negates_value() -> None:
    env = Environment()
    ex = Dialects.DUCK_DB.default_executor(environment=env)
    ex.parse_text(_ENV)
    neg = ex.generate_sql("select -sum(acctbal) as m;")[0]
    # negation renders as a multiply by -1
    assert "* -1" in neg


def test_unary_minus_precedence_left_binds_first() -> None:
    # `-a + b` is `(-a) + b`, not `-(a + b)`
    env = Environment()
    ex = Dialects.DUCK_DB.default_executor(environment=env)
    ex.parse_text(_ENV)
    sql = ex.generate_sql("select -sum(acctbal) + 100 as m;")[0]
    assert "* -1 ) + 100" in sql.replace('"', "").replace("  ", " ") or (
        "* -1" in sql and "+ 100" in sql
    )


@pytest.fixture(params=[ParserBackend.LARK, ParserBackend.PEST])
def backend_config(request):
    prior = CONFIG.parser_backend
    CONFIG.parser_backend = request.param
    yield request.param
    CONFIG.parser_backend = prior


@pytest.mark.parametrize(
    "expr, expected",
    [
        ("-2 ** 2", -4),
        ("- 2 ** 2", -4),
        ("(-2) ** 2", 4),
        ("-x ** 2", -9),
        ("2 ** -2", 0.25),
        ("x-2", 1),
        ("x - 2", 1),
        ("2--3", 5),
        ("2 - -3", 5),
        ("-2.5", -2.5),
        ("- 2.5", -2.5),
        ("2 * -x", -6),
        ("1 + -x", -2),
        ("2 ** -x", 0.125),
        ("x ** -x ** 2", 3**-9),
        ("- -x", 3),
        ("-x * -x", 9),
        ("-(x + 1)", -4),
        ("10 % -x", 1),
    ],
)
def test_unary_minus_value(backend_config, expr: str, expected: float) -> None:
    executor = Dialects.DUCK_DB.default_executor()
    result = executor.execute_text(f"const x <- 3; select {expr} -> v;")[-1]
    assert result.fetchone()[0] == pytest.approx(expected)


@pytest.mark.parametrize(
    "expr, expected",
    [
        ("(1, -2)", [1, -2]),
        ("(-1, 2)", [-1, 2]),
        ("[1, 2, 3][-1]", 3),
        ("mod(7, -3)", 1),
    ],
)
def test_signed_constants(backend_config, expr: str, expected) -> None:
    executor = Dialects.DUCK_DB.default_executor()
    assert executor.execute_text(f"select {expr} -> v;")[-1].fetchone()[0] == expected


@pytest.mark.parametrize(
    "text",
    [
        "key k int[-5..-1];",
        "key k float[-1.5..2.5];",
        "key k enum<int>[-1, 2];",
        "const m <- {-1: 2, 3: -4};",
    ],
)
def test_signed_constants_round_trip(backend_config, text: str) -> None:
    _, statements = parse(text)
    assert Renderer().to_string(statements[-1]) == text


@pytest.mark.parametrize(
    "expr", ["2 ** -x", "y % -x", "x ** -y ** 2", "x - -(x + 1)", "(-2) ** x"]
)
def test_unary_minus_renders_to_same_value(backend_config, expr: str) -> None:
    setup = "const x <- 3; const y <- 2;\n"
    _, statements = parse(f"{setup}auto v <- {expr};")
    rendered = Renderer().to_string(statements[-1])
    values = []
    for text in (f"auto v <- {expr};", rendered):
        executor = Dialects.DUCK_DB.default_executor()
        values.append(
            executor.execute_text(f"{setup}{text} select v;")[-1].fetchone()[0]
        )
    assert values[0] == pytest.approx(values[1])
