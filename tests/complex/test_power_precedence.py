from __future__ import annotations

import pytest

from trilogy import Dialects, parse
from trilogy.constants import CONFIG, ParserBackend
from trilogy.parsing.render import Renderer


@pytest.fixture(params=[ParserBackend.LARK, ParserBackend.PEST])
def backend(request):
    prior = CONFIG.parser_backend
    CONFIG.parser_backend = request.param
    yield request.param
    CONFIG.parser_backend = prior


@pytest.mark.parametrize(
    "expr, expected",
    [
        ("2 * 3 ** 2", 18),
        ("3 ** 2 * 2", 18),
        ("2 ** 3 ** 2", 512),
        ("(2 ** 3) ** 2", 64),
        ("36 / 3 ** 2", 4),
        ("1 + 2 ** 3", 9),
        ("- 2 ** 2", -4),
        ("-2 ** 2", -4),
        ("2 ** -1", 0.5),
        ("(2 * 3) ** 2", 36),
    ],
)
def test_power_precedence(backend, expr: str, expected: float) -> None:
    executor = Dialects.DUCK_DB.default_executor()
    assert executor.execute_text(f"select {expr} -> x;")[-1].fetchone()[0] == expected


def test_power_renders_round_trip(backend) -> None:
    text = (
        "key x int;\n"
        "property x.y <- 2 * x ** 2;\n"
        "property x.z <- x ** 3 ** 2;\n"
        "property x.w <- (x ** 3) ** 2;\n"
        "property x.v <- (2 * x) ** 2;"
    )
    _, statements = parse(text)
    renderer = Renderer()
    assert "\n".join(renderer.to_string(s) for s in statements) == text
