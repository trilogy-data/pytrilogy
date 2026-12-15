"""A select item takes the same boolean grammar as a derivation's body, so a
conjunction can be selected directly and every rendered condition reads back
(a datasource assertion's check is one such rendered select)."""

from __future__ import annotations

import pytest

from trilogy import Dialects
from trilogy.parsing.render import Renderer
from trilogy.parsing.v2.lark_backend import parse_lark
from trilogy.parsing.v2.pest_backend import parse_pest

_MODEL = """key id int;
property id.x int;
datasource t (id: id, x: x) grain (id)
query '''select * from (values (1, 3), (2, 9)) t(id, x)''';
"""

_CASES = [
    ("select id, x > 1 and x < 5 as ok order by id asc;", [(1, True), (2, False)]),
    ("select id, (x > 1 and x < 5) -> ok order by id asc;", [(1, True), (2, False)]),
    ("select id, x = 3 or x = 9 as ok order by id asc;", [(1, True), (2, True)]),
    (
        "select id, not (x = 3 and id = 1) as ok order by id asc;",
        [(1, False), (2, True)],
    ),
    ("select id, (x between 1 and 5) as ok order by id asc;", [(1, True), (2, False)]),
    (
        "select id, x >= 3 and x <= 3 or id = 2 as ok order by id asc;",
        [(1, True), (2, True)],
    ),
]


@pytest.mark.parametrize("backend", [parse_lark, parse_pest])
@pytest.mark.parametrize("query", [q for q, _ in _CASES])
def test_boolean_select_item_parses(backend, query: str) -> None:
    backend(_MODEL + query)


@pytest.mark.parametrize("query, expected", _CASES)
def test_boolean_select_item_evaluates_and_round_trips(query: str, expected) -> None:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(_MODEL)
    assert executor.execute_text(query)[-1].fetchall() == expected

    _, statements = executor.environment.parse(query)
    rendered = Renderer().to_string(statements[-1])
    fresh = Dialects.DUCK_DB.default_executor()
    fresh.parse_text(_MODEL)
    assert fresh.execute_text(rendered)[-1].fetchall() == expected


def test_constant_conjunction_selects_without_a_model() -> None:
    executor = Dialects.DUCK_DB.default_executor()
    assert executor.execute_text("select 2 >= 2 and 2 = 1 as ok;")[-1].fetchall() == [
        (False,)
    ]
