from types import SimpleNamespace

import pytest

from trilogy import Dialects, parse
from trilogy.core.exceptions import InvalidSyntaxException, UndefinedConceptException
from trilogy.core.models.author.concept import ConceptRef
from trilogy.parsing.v2.select_finalize.finalize import finalize_select_tree
from trilogy.parsing.v2.select_finalize.undefined import (
    _raise_undefined,
    _staged_addresses,
    _UndefinedRef,
    collect_clause_undefined,
    raise_collected_undefined,
)


class _Concepts(dict):
    def values(self):
        raise RuntimeError("no staged view")


class _Suggester:
    def __init__(self, matches: list[str] | None):
        self.matches = matches

    def _find_similar_concepts(self, address, extra_keys=None):
        if self.matches is None:
            raise RuntimeError("no suggestions")
        return self.matches


def _context(concepts: dict, matches: list[str] | None = None) -> SimpleNamespace:
    return SimpleNamespace(
        concepts=_Concepts(concepts),
        environment=SimpleNamespace(concepts=_Suggester(matches)),
    )


def test_staged_addresses_without_a_view_is_empty():
    assert _staged_addresses(_context({})) == []


def test_raise_undefined_skips_a_defined_concept():
    env = parse("key x int;")[0]
    context = _context({"local.x": env.concepts["local.x"]})
    assert _raise_undefined(context, "local.x") is None


def test_raise_undefined_names_the_line_and_suggestions():
    with pytest.raises(UndefinedConceptException) as err:
        _raise_undefined(_context({}, ["local.xx"]), "local.x", 3)
    assert (
        err.value.message
        == "line: 3: Undefined concept: local.x. Suggestions: ['local.xx']"
    )


def test_raise_undefined_without_suggestions():
    with pytest.raises(UndefinedConceptException) as err:
        _raise_undefined(_context({}), "local.x")
    assert err.value.message == "Undefined concept: local.x."
    assert err.value.suggestions == []


def test_collect_clause_undefined_keeps_the_fallback_line():
    refs = [ConceptRef(address="local.x"), ConceptRef(address="local.x")]
    assert collect_clause_undefined(_context({}), "WHERE", refs, 7) == [
        _UndefinedRef("local.x", "WHERE", 7, None),
        _UndefinedRef("local.x", "WHERE", 7, None),
    ]


def test_raise_collected_undefined_lists_each_once():
    records = [
        _UndefinedRef("local.a", "SELECT", 1, 4),
        _UndefinedRef("local.a", "SELECT", 1, 4),
        _UndefinedRef("local.b", "WHERE", None, None),
    ]
    with pytest.raises(UndefinedConceptException) as err:
        raise_collected_undefined(_context({}, ["local.ab"]), records)
    assert err.value.message == (
        "2 undefined concept references; fix all before re-running:\n"
        "  - local.a (line 1, col 4, in SELECT); did you mean: local.ab?\n"
        "  - local.b (in WHERE); did you mean: local.ab?"
    )
    assert err.value.suggestions == ["local.ab", "local.ab"]


def test_raise_collected_undefined_survives_a_failed_suggestion():
    records = [
        _UndefinedRef("local.a", "SELECT", 1, None),
        _UndefinedRef("local.b", "SELECT", 2, None),
    ]
    with pytest.raises(UndefinedConceptException) as err:
        raise_collected_undefined(_context({}), records)
    assert "did you mean" not in err.value.message


_SALES = """key sale_id int;
property sale_id.brand string;
property sale_id.amount float;
datasource sales (sale_id, brand, amount) grain (sale_id) address t;
"""


def test_order_by_an_aggregate_that_is_no_output():
    with pytest.raises(InvalidSyntaxException, match="add it to SELECT"):
        parse(_SALES + "select brand, amount order by sum(amount) desc;")


def test_a_rename_back_to_its_source_names_the_definition():
    with pytest.raises(InvalidSyntaxException, match=r"defined at line 2"):
        parse(_SALES + "auto b2 <- brand;\nselect b2 as brand;")


def test_having_grouping_under_rollup_is_a_hidden_output():
    sql = (
        Dialects.DUCK_DB.default_executor()
        .generate_sql(
            _SALES + "select *rollup((select brand, sum(amount) as total "
            "having grouping(brand) = 0), brand);"
        )[-1]
        .lower()
    )
    assert "grouping(" in sql


def test_finalize_select_tree_of_nothing():
    assert finalize_select_tree(None, _context({})) is None  # type: ignore[arg-type]
