import pytest

from trilogy.core.constants import ALL_ROWS_ADDRESS
from trilogy.core.enums import (
    AggregateGroupingMode,
    BooleanOperator,
    ComparisonOperator,
    Derivation,
    FunctionType,
    Granularity,
    Ordering,
    Purpose,
    WindowOrder,
)
from trilogy.core.models.author.concept import (
    Concept,
    ConceptArgs,
    ConceptRef,
    Grain,
    LooseConceptList,
    Metadata,
    Namespaced,
    ReferenceReplaceable,
    UndefinedConcept,
    compute_safe_address,
)
from trilogy.core.models.author.conditions import (
    Between,
    Comparison,
    Conditional,
    Parenthetical,
)
from trilogy.core.models.author.functions import (
    AggregateWrapper,
    Function,
    FunctionCallWrapper,
    OrderItem,
    Window,
)
from trilogy.core.models.author.lineage import OrderBy
from trilogy.core.models.core import DataType
from trilogy.core.models.derivation import (
    calculate_derivation,
    calculate_granularity,
    lineage_has_inline_aggregate,
)


def key(name: str) -> Concept:
    return Concept(name=name, datatype=DataType.INTEGER, purpose=Purpose.KEY)


def count_of(ref: ConceptRef) -> Function:
    return Function(
        operator=FunctionType.COUNT,
        output_datatype=DataType.INTEGER,
        output_purpose=Purpose.METRIC,
        arguments=[ref],
    )


def add_of(*args) -> Function:
    return Function(
        operator=FunctionType.ADD,
        output_datatype=DataType.INTEGER,
        output_purpose=Purpose.PROPERTY,
        arguments=list(args),
    )


def test_loose_concept_list():
    a, b = key("a"), key("b")
    both = LooseConceptList(concepts=[a, b.reference])
    only_a = LooseConceptList.validate([a])
    assert both.addresses == {"local.a", "local.b"}
    assert both.sorted_addresses == ["local.a", "local.b"]
    assert str(both) == "lcl['local.a', 'local.b']"
    assert list(both) == [a, b.reference]
    assert both == LooseConceptList(concepts=[b, a])
    assert both != "local.a"
    assert only_a.issubset(both) and not both.issubset(only_a)
    assert only_a.issubset("local.a") is False
    assert "local.a" in both and a in both and 1 not in both
    assert both.difference(only_a) == {"local.b"}
    assert only_a.difference("local.a") is False
    assert not only_a.isdisjoint(both)
    assert only_a.isdisjoint("local.a") is False


def test_concept_ref_and_undefined():
    ref = ConceptRef(address="local.a", metadata=Metadata(line_number=4))
    assert ref.line_no == 4
    assert ConceptRef(address="local.a").line_no is None
    assert hash(ref) == hash("local.a")
    undefined = UndefinedConcept(address="local.missing")
    assert undefined.reference is undefined
    assert undefined.purpose == Purpose.UNKNOWN
    assert compute_safe_address("", "a.b") == "a_b"


def test_base_interfaces_raise():
    with pytest.raises(NotImplementedError):
        Namespaced().with_namespace("x")
    with pytest.raises(NotImplementedError):
        ReferenceReplaceable().with_reference_replacement([])
    with pytest.raises(NotImplementedError):
        assert ConceptArgs().concept_arguments


def test_grain_dunders():
    grain = Grain(components={"local.a"})
    assert hash(grain) == hash(frozenset({"local.a"}))
    assert 0 + grain is grain
    assert (Grain(components={"local.b"}) + grain).components == {
        "local.a",
        "local.b",
    }
    assert grain != ["local.a"]
    assert grain == [key("a")]


def test_concept_validation():
    with pytest.raises(ValueError):
        Concept(name="a", datatype=DataType.INTEGER, purpose=Purpose.AUTO)
    with pytest.raises(SyntaxError):
        Concept(
            name="a",
            datatype=DataType.INTEGER,
            purpose=Purpose.METRIC,
            grain="nonsense",  # type: ignore[arg-type]
        )
    a = key("a")
    copied = a.duplicate()
    assert copied == a and copied is not a


def test_condition_hashes_and_sums():
    a, b = key("a").reference, key("b").reference
    comparison = Comparison(left=a, right=1, operator=ComparisonOperator.EQ)
    conditional = Conditional(
        left=comparison, right=comparison, operator=BooleanOperator.AND
    )
    between = Between(left=a, low=1, high=2)
    paren = Parenthetical(content=comparison)
    assert hash(comparison) == hash(repr(comparison))
    assert hash(conditional) == hash(repr(conditional))
    assert hash(between) == hash(repr(between))
    assert paren + None is paren
    assert isinstance(paren + comparison, Conditional)
    with pytest.raises(ValueError):
        paren + 1
    with pytest.raises(ValueError):
        conditional + b


def test_function_strings():
    a, b = key("a").reference, key("b").reference
    assert str(Window(count=3, window_order=WindowOrder.ASCENDING)) == (
        "Window<WindowOrder.ASCENDING>"
    )
    wrapper = AggregateWrapper(
        function=count_of(a),
        grouping=AggregateGroupingMode.GROUPING_SETS,
        grouping_sets=[[b], []],
    )
    assert str(wrapper).endswith("<[['ref:local.b'], []]>")
    assert wrapper.output_purpose == Purpose.METRIC


def test_derivation_branches():
    a = key("a").reference
    count = count_of(a)
    wrapped = FunctionCallWrapper(content=count, name="f", args=[a])
    assert calculate_derivation(wrapped, Purpose.METRIC) == Derivation.AGGREGATE
    assert calculate_derivation(add_of(a, 1), Purpose.CONSTANT) == Derivation.CONSTANT
    assert calculate_derivation(add_of(a, 1), Purpose.PROPERTY) == Derivation.ROOT
    assert lineage_has_inline_aggregate(add_of(count, 1))
    assert not lineage_has_inline_aggregate(add_of(a, 1))
    assert (
        calculate_granularity(
            Derivation.AGGREGATE, Grain(components={ALL_ROWS_ADDRESS}), count
        )
        == Granularity.SINGLE_ROW
    )


def test_order_items():
    a = key("a").reference
    by_ref = OrderItem(expr=a, order=Ordering.ASCENDING)
    by_function = OrderItem(expr=add_of(a, 1), order=Ordering.DESCENDING)
    assert by_ref.row_arguments == [a] and by_ref.existence_arguments == []
    assert by_function.row_arguments == [a]
    assert by_function.existence_arguments == []
    assert by_ref.output_datatype == DataType.INTEGER
    namespaced = OrderBy(items=[by_ref]).with_namespace("ns")
    assert namespaced.items[0].expr == ConceptRef(address="ns.a")
