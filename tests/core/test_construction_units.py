import pytest

from trilogy import parse
from trilogy.core.construction.concepts import (
    parenthetical_to_concept,
    window_item_to_concept,
)
from trilogy.core.construction.nullability import (
    _NO_LITERAL,
    _case_when_atoms,
    _condition_literal,
    _expr_is_nullable,
    _resolve_concept,
)
from trilogy.core.enums import ComparisonOperator, FunctionType, Purpose
from trilogy.core.models.author.concept import Concept, ConceptRef
from trilogy.core.models.author.conditions import Comparison, Parenthetical
from trilogy.core.models.author.functions import CaseElse, CaseWhen, Function
from trilogy.core.models.author.grain_reduction import (
    _contains_inline_grouping,
    _grain_contribution,
    concept_is_relevant,
    concepts_to_grain_concepts_ordered,
    reads_select_aggregate,
)
from trilogy.core.models.core import DataType


def _constant(*args) -> Function:
    return Function(
        operator=FunctionType.CONSTANT,
        output_datatype=DataType.INTEGER,
        output_purpose=Purpose.CONSTANT,
        arguments=list(args),
        arg_count=len(args),
    )


@pytest.fixture
def env():
    return parse("key x int;\nproperty x.y int?;")[0]


def test_condition_literal_unwraps_a_constant():
    assert _condition_literal(Parenthetical(content=_constant(3))) == 3
    assert _condition_literal(_constant(1, 2)) is _NO_LITERAL


def test_resolve_concept(env):
    x = env.concepts["local.x"]
    assert _resolve_concept(x, env) is x
    assert _resolve_concept(3, env) is None


def test_case_when_atoms_refuse_what_they_cannot_read(env):
    assert _case_when_atoms(FunctionType.SIMPLE_CASE, [], env) is None
    assert _case_when_atoms(FunctionType.SIMPLE_CASE, [1, 2], env) is None
    assert _case_when_atoms(FunctionType.CASE, [1], env) is None
    branch = CaseWhen(
        comparison=Parenthetical(content=1),  # type: ignore[arg-type]
        expr=1,
    )
    assert _case_when_atoms(FunctionType.CASE, [branch], env) is None


def test_case_when_atoms_read_a_concept_on_the_right(env):
    branch = CaseWhen(
        comparison=Comparison(
            left=1,
            right=env.concepts["local.x"].reference,
            operator=ComparisonOperator.EQ,
        ),
        expr=1,
    )
    atoms = _case_when_atoms(FunctionType.CASE, [branch], env)
    assert atoms is not None and "local.x" in atoms


def test_expr_is_nullable(env):
    assert _expr_is_nullable(env.concepts["local.y"], env)
    assert not _expr_is_nullable(ConceptRef(address="local.missing"), env)
    assert _expr_is_nullable(CaseElse(expr=env.concepts["local.y"].reference), env)


def test_grain_reduction_needs_an_environment_for_references():
    with pytest.raises(SyntaxError):
        concept_is_relevant(
            ConceptRef(address="local.x", datatype=DataType.INTEGER), [], None
        )
    with pytest.raises(ValueError):
        concepts_to_grain_concepts_ordered(["local.x"], None)


def _fn(operator: FunctionType, *args) -> Function:
    return Function(
        operator=operator,
        output_datatype=DataType.INTEGER,
        output_purpose=Purpose.METRIC,
        arguments=list(args),
    )


def test_resolve_concept_of_a_missing_reference(env):
    assert _resolve_concept(ConceptRef(address="local.missing"), env) is None


def test_an_inline_aggregate_function_reads_the_select(env):
    x = env.concepts["local.x"]
    concept = parse("key x int;\nauto w <- row_number x order by x;")[0].concepts[
        "local.w"
    ]
    concept.lineage = _fn(FunctionType.SUM, x.reference)
    assert reads_select_aggregate(concept, env.concepts.get)


def test_inline_grouping_found_once_per_node(env):
    grouping = _fn(FunctionType.GROUPING, env.concepts["local.x"].reference)
    assert _contains_inline_grouping(_fn(FunctionType.ADD, grouping, grouping))
    assert not _contains_inline_grouping(_fn(FunctionType.ADD, 1, 2))


def _derived(lineage) -> Concept:
    concept = parse("key x int;\nauto d <- x + 1;")[0].concepts["local.d"]
    concept.lineage = lineage
    return concept


def test_relevance_of_basic_expressions(env):
    x = env.concepts["local.x"]
    spine = _derived(_fn(FunctionType.DATE_SPINE, x.reference))
    assert concept_is_relevant(spine, [], env)
    wrapped = _derived(Parenthetical(content=x.reference))
    assert concept_is_relevant(wrapped, [], env)
    assert not concept_is_relevant(wrapped, [x], env)


def test_a_key_its_keys_cover_is_not_relevant(env):
    key = parse("key z int;")[0].concepts["local.z"]
    key.keys = {"local.x"}
    assert not concept_is_relevant(key, [env.concepts["local.x"]], env)


def test_an_alias_without_a_source_contributes_itself(env):
    bare = _derived(_fn(FunctionType.ALIAS, 1))
    assert _grain_contribution(bare, lambda _: None, env) == [bare]
    missing = _derived(_fn(FunctionType.ALIAS, ConceptRef(address="local.gone")))
    assert _grain_contribution(missing, lambda _: None, env) == [missing]


def test_inline_grouping_walks_each_node_once(env):
    grouping = _fn(FunctionType.GROUPING, env.concepts["local.x"].reference)
    assert _contains_inline_grouping(Parenthetical(content=grouping))
    inner = _fn(FunctionType.ADD, 1, 2)
    assert not _contains_inline_grouping(_fn(FunctionType.ADD, inner, inner))


def test_construction_refuses_unknown_shapes(env):
    with pytest.raises(NotImplementedError):
        window_item_to_concept(object(), "w", "local", env)  # type: ignore[arg-type]
    with pytest.raises(NotImplementedError):
        parenthetical_to_concept(
            Parenthetical(content=object()), "p", "local", env  # type: ignore[arg-type]
        )
