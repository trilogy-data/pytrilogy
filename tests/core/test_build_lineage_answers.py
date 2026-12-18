import pytest

from trilogy.core.enums import (
    BooleanOperator,
    ComparisonOperator,
    FunctionType,
    Ordering,
    Purpose,
    WindowType,
)
from trilogy.core.models.build.concept import (
    BuildConcept,
    BuildConceptArgs,
    BuildGrain,
    canonical_str_for_hash,
)
from trilogy.core.models.build.conditions import (
    BuildComparison,
    BuildConditional,
    BuildParenthetical,
    BuildWhereClause,
    ConstantInlineable,
)
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildCaseElse,
    BuildCaseWhen,
    BuildFilterItem,
    BuildFunction,
    BuildNavigationWindowItem,
    BuildNumberingWindowItem,
    BuildOrderItem,
)
from trilogy.core.models.build.rollups import aggregate_filter
from trilogy.core.models.core import DataType
from trilogy.core.models.environment.environment import Environment


def _bc(name: str, purpose: Purpose = Purpose.PROPERTY, lineage=None) -> BuildConcept:
    return BuildConcept(
        name=name,
        canonical_name=name,
        datatype=DataType.INTEGER,
        purpose=purpose,
        build_is_aggregate=False,
        namespace="test",
        grain=BuildGrain(),
        lineage=lineage,
    )


@pytest.fixture(scope="module")
def build_env():
    env = Environment()
    env.parse("""
key id int;
property id.amt int;
const c <- 5;
auto total <- sum(amt);
auto big <- amt ? amt > 3;
datasource t (id: id, amt: amt) grain (id) query '''select 1 as id, 5 as amt''';
""")
    return env.materialize_for_select()


def _gt(left, right) -> BuildComparison:
    return BuildComparison(left=left, right=right, operator=ComparisonOperator.GT)


def test_comparison_inline_constant(build_env):
    const = build_env.concepts["local.c"]
    other = _bc("x")
    assert _gt(const, other).inline_constant(const).left == 5
    assert _gt(other, const).inline_constant(const).right == 5
    nested = _gt(BuildParenthetical(content=_gt(const, 1)), other)
    inlined = nested.inline_constant(const)
    assert inlined.left.content.left == 5
    assert inlined.right is other


def test_conditional_inline_constant(build_env):
    const = build_env.concepts["local.c"]
    other = _bc("x")
    conditional = BuildConditional(
        left=_gt(const, 1), right=const, operator=BooleanOperator.AND
    )
    inlined = conditional.inline_constant(const)
    assert inlined.left.left == 5
    assert inlined.right == 5
    plain = BuildConditional(left=other, right=other, operator=BooleanOperator.OR)
    kept = plain.inline_constant(const)
    assert kept.left is other and kept.right is other
    flipped = BuildConditional(
        left=const, right=_gt(const, 1), operator=BooleanOperator.OR
    )
    assert flipped.inline_constant(const).left == 5


def test_constant_value_only_for_constants(build_env):
    assert build_env.concepts["local.c"].constant_value == 5
    with pytest.raises(TypeError):
        assert build_env.concepts["local.total"].constant_value
    with pytest.raises(NotImplementedError):
        assert BuildConceptArgs().concept_arguments
    with pytest.raises(NotImplementedError):
        ConstantInlineable().inline_constant(_bc("x"))


def test_aggregate_lineage(build_env):
    total = build_env.concepts["local.total"]
    wrapper = total.aggregate_lineage
    assert isinstance(wrapper, BuildAggregateWrapper)
    assert wrapper.as_aggregate is wrapper
    assert wrapper.datatype == wrapper.function.datatype
    assert wrapper.output_datatype == wrapper.function.output_datatype
    assert wrapper.output_purpose == wrapper.function.output_purpose
    assert build_env.concepts["local.amt"].aggregate_lineage is None


def test_aggregate_filter_answers(build_env):
    big = build_env.concepts["local.big"]
    amt = build_env.concepts["local.amt"]
    content, where = aggregate_filter(big)
    assert content.address == amt.address
    assert isinstance(where, BuildWhereClause)
    assert aggregate_filter(big.lineage) is None
    assert aggregate_filter(5) is None
    assert aggregate_filter(amt) is None
    case = BuildFunction(
        operator=FunctionType.CASE,
        arguments=[BuildCaseWhen(comparison=_gt(amt, 3), expr=amt)],
        output_data_type=DataType.INTEGER,
    )
    assert aggregate_filter(case)[0] is amt
    with_else = BuildFunction(
        operator=FunctionType.CASE,
        arguments=[
            BuildCaseWhen(comparison=_gt(amt, 3), expr=amt),
            BuildCaseElse(expr=0),
        ],
        output_data_type=DataType.INTEGER,
    )
    assert with_else.case_filter is None
    literal = BuildFunction(
        operator=FunctionType.CASE,
        arguments=[BuildCaseWhen(comparison=_gt(amt, 3), expr=1)],
        output_data_type=DataType.INTEGER,
    )
    assert literal.case_filter is None


def test_filter_item_answers(build_env):
    item = build_env.concepts["local.big"].lineage
    assert isinstance(item, BuildFilterItem)
    assert item.output_datatype == DataType.INTEGER
    assert item.output_purpose == build_env.concepts["local.amt"].purpose
    assert item.content_concept_arguments == [item.content]
    assert canonical_str_for_hash(item).startswith("<Filter: ")
    inline = BuildFilterItem(
        content=BuildParenthetical(content=item.content), where=item.where
    )
    assert inline.concept_filter is None
    assert inline.content_concept_arguments == [item.content]
    assert BuildFilterItem(content=1, where=item.where).content_concept_arguments == []


def test_order_and_window_items():
    x = _bc("x")
    paren = BuildOrderItem(expr=BuildParenthetical(content=x), order=Ordering.ASCENDING)
    assert paren.row_arguments == [x]
    assert paren.existence_arguments == []
    assert paren.output_datatype == DataType.INTEGER
    plain = BuildOrderItem(expr=x, order=Ordering.ASCENDING)
    assert plain.existence_arguments == []
    numbering = BuildNumberingWindowItem(
        type=WindowType.ROW_NUMBER, arguments=[], order_by=[plain], over=[x]
    )
    assert numbering.output_purpose == Purpose.PROPERTY
    lag = BuildNavigationWindowItem(type=WindowType.LAG, content=x, order_by=[plain])
    assert lag.output_purpose == Purpose.PROPERTY
    assert lag.output_datatype == DataType.INTEGER
    assert "LAG" in canonical_str_for_hash(lag).upper()


def test_grain_algebra():
    a = BuildGrain(components={"t.a"})
    b = BuildGrain(components={"t.b"})
    assert a.without_condition() is a
    assert a.isdisjoint(b)
    assert a.intersection(a + b).components == {"t.a"}
    assert sum([a, b]).components == {"t.a", "t.b"}
    where = BuildWhereClause(conditional=_gt(_bc("x"), 1))
    filtered = BuildGrain(components={"t.a"}, where_clause=where)
    assert filtered.without_condition().where_clause is None
    assert (a + filtered).where_clause == where
    assert (filtered + filtered).where_clause == where
