import pytest

from trilogy import parse
from trilogy.core.enums import ComparisonOperator
from trilogy.core.exceptions import UndefinedConceptException
from trilogy.core.models.author.concept import UndefinedConcept
from trilogy.core.models.author.conditions import Comparison, WhereClause
from trilogy.core.models.datasource.env_prefix import (
    apply_env_prefix,
    strip_env_prefix,
)
from trilogy.core.statements.author import SelectStatement, _is_aggregate_lineage

MODEL = """key x int;
metric by_x <- sum(x) by x;
datasource t (x) grain (x) address t;
select sum(x) as total where x > 1;
"""


def _scalar_select():
    env, statements = parse(MODEL)
    select = statements[-1]
    assert isinstance(select, SelectStatement)
    return env, select


def _where(left) -> list[WhereClause]:
    return [
        WhereClause(
            conditional=Comparison(left=left, right=2, operator=ComparisonOperator.GT)
        )
    ]


def test_where_undefined_resolves_to_the_environment_concept():
    env, select = _scalar_select()
    x = env.concepts["local.x"]
    select.where_clauses = _where(
        UndefinedConcept(address=x.address, datatype=x.datatype)
    )
    select.validate_syntax(env)
    assert not isinstance(select.where_clause.conditional.left, UndefinedConcept)


def test_where_undefined_missing_from_the_environment_raises():
    env, select = _scalar_select()
    select.where_clauses = _where(UndefinedConcept(address="local.nope"))
    with pytest.raises(UndefinedConceptException):
        select.validate_syntax(env)


def test_scalar_where_on_a_select_aggregate_raises():
    env, select = _scalar_select()
    select.where_clauses = _where(env.concepts["local.total"].reference)
    with pytest.raises(SyntaxError, match="Cannot reference an aggregate derived"):
        select.validate_syntax(env)


def test_aggregate_lineage_kinds():
    env, _ = _scalar_select()
    assert _is_aggregate_lineage(env.concepts["local.total"].lineage)
    assert _is_aggregate_lineage(env.concepts["local.by_x"].lineage)
    assert _is_aggregate_lineage(env.concepts["local.by_x"].lineage.function)
    assert not _is_aggregate_lineage(None)


def test_env_prefix_leaves_unnamed_and_unsuffixed_files():
    assert apply_env_prefix("data/", "dev", is_file=True) == "data/"
    assert strip_env_prefix("data/noext", "dev", is_file=True) == "data/noext"
