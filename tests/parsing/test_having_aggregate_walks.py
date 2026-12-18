from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    FunctionType,
    Purpose,
)
from trilogy.core.having_normalization.aggregates import (
    _aggregate_full_signature,
    _aggregate_node_has_nested_aggregate,
    _bare_row_refs,
    _collect_condition_aggregates,
    scalar_where_aggregate_advice,
)
from trilogy.core.models.author.concept import ConceptRef
from trilogy.core.models.author.conditions import Comparison, Conditional, Parenthetical
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    Function,
    FunctionCallWrapper,
)
from trilogy.core.models.core import DataType

_X = ConceptRef(address="local.x")
_Y = ConceptRef(address="local.y")


def _fn(op: FunctionType, *args) -> Function:
    return Function(
        operator=op,
        output_datatype=DataType.INTEGER,
        output_purpose=Purpose.METRIC,
        arguments=list(args),
    )


def _gt(left) -> Comparison:
    return Comparison(left=left, right=0, operator=ComparisonOperator.GT)


def test_bare_aggregate_function_signature():
    assert _aggregate_full_signature(_fn(FunctionType.SUM, _X)) == (
        FunctionType.SUM,
        ("local.x",),
        (),
    )


def test_condition_aggregates_through_every_container():
    bare = _fn(FunctionType.SUM, _X)
    macro = FunctionCallWrapper(content=_fn(FunctionType.MAX, _Y), name="m", args=[])
    wrapped = FunctionCallWrapper(
        content=_fn(FunctionType.ADD, _X, 1), name="n", args=[_fn(FunctionType.MIN, _Y)]
    )
    condition = Conditional(
        left=_gt(bare),
        right=Conditional(
            left=_gt(macro), right=_gt(wrapped), operator=BooleanOperator.AND
        ),
        operator=BooleanOperator.AND,
    )
    found = _collect_condition_aggregates(condition)
    assert found[0] is bare
    assert found[1] is macro
    assert [f.operator for f in found[2:]] == [FunctionType.MIN]


def test_nested_aggregate_under_bare_function():
    nested = _fn(
        FunctionType.AVG,
        Parenthetical(content=_fn(FunctionType.ADD, _fn(FunctionType.SUM, _X), 1)),
    )
    assert _aggregate_node_has_nested_aggregate(nested)
    assert not _aggregate_node_has_nested_aggregate(_fn(FunctionType.AVG, _X))
    assert not _aggregate_node_has_nested_aggregate(_X)


def test_scalar_advice_for_grouped_aggregate_asks_for_grain():
    grouped = AggregateWrapper(function=_fn(FunctionType.SUM, _X), by=[_Y])
    advice = scalar_where_aggregate_advice("total", grouped)
    assert "explicit `by <grain>`" in advice
    assert "having total > ..." in advice


def test_bare_row_refs_stop_at_aggregate_functions():
    expr = _fn(FunctionType.ADD, _X, _fn(FunctionType.SUM, _Y))
    assert _bare_row_refs(expr) == [_X]
