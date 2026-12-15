"""A select item takes the same boolean grammar as a derivation's body, so a
conjunction can be selected directly and every rendered condition reads back
(a datasource assertion's check is one such rendered select). A selected
predicate is a row-level derivation of the concepts it reads, never a
constant, so it also holds inside a rowset and under a filter."""

from __future__ import annotations

import pytest

from trilogy import Dialects, Environment
from trilogy.core.enums import Derivation, Purpose
from trilogy.parsing.render import Renderer
from trilogy.parsing.v2.lark_backend import parse_lark
from trilogy.parsing.v2.pest_backend import parse_pest

_MODEL = """key id int;
property id.x int;
datasource t (id: id, x: x) grain (id)
query '''select * from (values (1, 3), (2, 9), (3, 4)) t(id, x)''';
"""

_PREDICATES = {
    "and": ("x > 1 and x < 5", [True, False, True]),
    "parenthesized": ("(x > 1 and x < 5)", [True, False, True]),
    "or": ("x = 3 or x = 9", [True, True, False]),
    "or under and": ("(x = 3 or x = 9) and id = 1", [True, False, False]),
    "and under or": ("x = 3 or x = 9 and id = 1", [True, False, False]),
    "not": ("not (x = 3 and id = 1)", [False, True, True]),
    "between": ("x between 1 and 5", [True, False, True]),
    "between under and": ("(x between 1 and 5) and not (id = 3)", [True, False, False]),
}


def _executor():
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(_MODEL)
    return executor


def _rows(predicate: str) -> list[tuple]:
    return [(i + 1, v) for i, v in enumerate(_PREDICATES[predicate][1])]


@pytest.mark.parametrize("backend", [parse_lark, parse_pest])
@pytest.mark.parametrize("predicate", _PREDICATES)
def test_boolean_select_item_parses(backend, predicate: str) -> None:
    backend(_MODEL + f"select id, {_PREDICATES[predicate][0]} as ok;")


@pytest.mark.parametrize("predicate", _PREDICATES)
def test_selected_predicate_is_a_row_level_derivation(predicate: str) -> None:
    env = Environment()
    env.parse(_MODEL + f"select id, {_PREDICATES[predicate][0]} as ok;")
    ok = env.concepts["ok"]
    assert ok.derivation == Derivation.BASIC
    assert ok.purpose == Purpose.PROPERTY


@pytest.mark.parametrize("predicate", _PREDICATES)
def test_selected_predicate_evaluates(predicate: str) -> None:
    query = f"select id, {_PREDICATES[predicate][0]} as ok order by id asc;"
    assert _executor().execute_text(query)[-1].fetchall() == _rows(predicate)


@pytest.mark.parametrize("predicate", _PREDICATES)
def test_selected_predicate_inside_a_rowset(predicate: str) -> None:
    query = (
        f"with r as select id, {_PREDICATES[predicate][0]} as ok;\n"
        "select r.id, r.ok order by r.id asc;"
    )
    assert _executor().execute_text(query)[-1].fetchall() == _rows(predicate)


def test_selected_predicate_filters_as_a_row_value() -> None:
    query = "select id, x > 1 and x < 5 as ok having ok = true order by id asc;"
    assert _executor().execute_text(query)[-1].fetchall() == [(1, True), (3, True)]


@pytest.mark.parametrize("predicate", _PREDICATES)
def test_rendered_select_reads_back_with_the_same_rows(predicate: str) -> None:
    query = f"select id, {_PREDICATES[predicate][0]} as ok order by id asc;"
    env = Environment()
    env.parse(_MODEL)
    _, statements = env.parse(query)
    rendered = Renderer().to_string(statements[-1])
    assert _executor().execute_text(rendered)[-1].fetchall() == _rows(predicate)


def test_constant_conjunction_selects_without_a_model() -> None:
    executor = Dialects.DUCK_DB.default_executor()
    assert executor.execute_text("select 2 >= 2 and 2 = 1 as ok;")[-1].fetchall() == [
        (False,)
    ]
