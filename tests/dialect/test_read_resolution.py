"""`ReadResolver` reads what the renderer reads, with none of its SQL."""

from unittest.mock import Mock

import pytest

from trilogy import Dialects, Environment
from trilogy.core.enums import FunctionType
from trilogy.core.models.build.concept import BuildConcept
from trilogy.core.models.build.conditions import BuildParenthetical
from trilogy.core.models.build.functions import (
    BuildAggregateWrapper,
    BuildFilterItem,
    BuildFunction,
    BuildNumberingWindowItem,
)
from trilogy.core.models.core import DataType
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.core.models.execute.cte_reads import INVALID_ALIAS_PREFIX
from trilogy.core.models.execute.sources import SemiJoinFilter
from trilogy.dialect import read_resolution
from trilogy.dialect.base import BaseDialect
from trilogy.dialect.base_membership import common_existence_source
from trilogy.dialect.read_decisions import ExistenceSource, union_arm
from trilogy.dialect.read_resolution import (
    ReadNode,
    ReadResolver,
    Unresolvable,
    _bare_column,
    _whole_argument,
)

MODEL = """
key order_id int;
key store_id int;
property order_id.amount float;
property order_id.tags list<string>;
property store_id.region string;

datasource orders (id: order_id, store: store_id, amt: amount, tags: tags)
grain (order_id) address orders_table;

datasource stores (id: store_id, region: region)
grain (store_id) address stores_table;
"""

QUERIES = {
    "join": "select region, sum(amount) as total;",
    "filter": "select region, sum(amount ? amount > 10) as big;",
    "having": "select region, sum(amount) as total having total > 100;",
    "order": "select region, count(order_id) as n order by n desc, region asc;",
    "window": "select order_id, rank order_id by amount desc as ranked;",
    "membership": """with big as select store_id where amount > 10;
select region where store_id in big.store_id;""",
    "tuple": """with big as select store_id, order_id, count(amount) as n;
select amount where (store_id, order_id) in (big.store_id, big.order_id);""",
    "values": "select order_id where store_id in (1, 2, 3);",
    "unnest": "select unnest(tags) as tag, count(order_id) as n;",
    "union": """select region as r1, sum(amount) as total
merge select region as r2, count(order_id) as n align grp: r1, r2;""",
    "case": """select order_id,
case when amount > 10 then region else 'small' end as bucket;""",
    "between": "select order_id where amount between 1 and 5;",
    "simple_case": """select order_id,
case region when 'east' then 1 when 'west' then 2 else 0 end as zone;""",
    "tuple_expression": """with big as select store_id, order_id, count(amount) as n;
select amount
where (store_id, order_id::string) in (big.store_id, big.order_id::string);""",
    "expression_membership": """with big as select store_id, count(amount) as n;
select region where store_id::string in (big.store_id::string);""",
    "array_membership": "select order_id where region in tags;",
    "lag": "select order_id, lag 1 amount by order_id asc as prior;",
    "rollup": "select *rollup((select region, sum(amount) as total), region);",
}


def ctes(text: str) -> list[CTE | UnionCTE]:
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    return executor.parse_text(MODEL + text)[-1].ctes


def probe() -> BaseDialect:
    dialect = BaseDialect()
    dialect.SUPPORTS_AGGREGATE_GROUPING_MODES = True
    dialect.SUPPORTS_QUALIFY = True
    return dialect


@pytest.mark.parametrize("name", QUERIES)
def test_resolved_reads_are_the_rendered_reads(name: str):
    planned = ctes(QUERIES[name])
    assert planned
    for cte in planned:
        renderer = probe()
        renderer.render_cte(cte)
        rendered = {k: v for k, v in renderer.used_map.items() if v}
        assert ReadResolver(probe()).cte(cte).used_map() == rendered


def rendered_bare(renderer: BaseDialect, text: str) -> tuple[str, str] | None:
    parts = text.split(renderer.QUOTE_CHARACTER)
    if len(parts) != 5 or parts[0] or parts[2] != "." or parts[4]:
        return None
    return parts[1], parts[3]


@pytest.mark.parametrize("name", QUERIES)
def test_a_bare_column_is_the_one_rendered(name: str):
    for cte in ctes(QUERIES[name]):
        if not isinstance(cte, CTE):
            continue
        for column in cte.output_columns:
            renderer = probe()
            text = renderer.render_concept_sql(column, cte, alias=False)
            resolved = ReadResolver(probe()).concept(column, cte).bare
            assert resolved == rendered_bare(renderer, text), text


def test_a_function_writing_one_argument_whole_keeps_its_bare_column():
    (orders,) = ctes("select order_id, amount;")
    amount = next(c for c in orders.output_columns if c.address == "local.amount")
    resolver = ReadResolver(probe())
    function = Mock(spec=BuildFunction)
    function.arguments = [amount, amount]
    function.operator = FunctionType.GROUP
    node = ReadNode()
    resolver._function_lineage(node, function, orders, False)
    assert node.bare is not None
    assert node.bare == resolver.concept(amount, orders).bare
    function.operator = FunctionType.COALESCE
    wrapped = ReadNode()
    resolver._function_lineage(wrapped, function, orders, False)
    assert wrapped.bare is None and wrapped.used_map() == node.used_map()


def test_a_template_that_inspects_its_arguments_is_not_bare():
    assert _whole_argument(Mock(side_effect=KeyError), 1, []) is None


def test_a_dotted_or_expression_alias_is_not_bare():
    (orders,) = ctes("select order_id, amount;")
    assert _bare_column(orders, [("orders", "a.b")]) is None
    assert _bare_column(orders, [("orders", "a"), ("orders", "b")]) is None
    assert _bare_column(orders, [("orders", "a"), ("orders", "a")]) is not None


def test_a_read_node_counts_a_shared_child_once():
    shared = ReadNode(reads=[("p", "a")])
    root = ReadNode(reads=[("p", "b"), ("q", "a")], children=[shared, shared])
    assert root.used_map() == {"p": {"a", "b"}, "q": {"a"}}


def test_a_read_node_sizes_a_shared_child_at_each_use():
    shared = ReadNode(reads=[("p", "a")], terms=2)
    root = ReadNode(reads=[("p", "b")], children=[shared, shared], terms=1)
    assert root.read_counts() == {("p", "a"): 2, ("p", "b"): 1}
    assert root.size() == 8


def test_a_strict_read_with_no_source_is_unresolvable():
    (stores,) = ctes("select store_id, region;")
    region = next(c for c in stores.output_columns if c.address == "local.region")
    (orders,) = ctes("select order_id, amount;")
    resolver = ReadResolver(probe())
    assert resolver.concept(region, orders).used_map() == {}
    with pytest.raises(Unresolvable):
        resolver.concept(region, orders, strict=True)
    with pytest.raises(Unresolvable):
        resolver.concept(region, orders, strict=True)


def literal_node(expression: object) -> ReadNode:
    node = ReadNode()
    ReadResolver(probe()).expr(node, expression, None)
    return node


@pytest.mark.parametrize(
    "expression, terms",
    [
        (Mock(spec=BuildParenthetical, content=[1, 2]), 3),
        (Mock(spec=BuildAggregateWrapper, function=1), 2),
        (Mock(spec=BuildFilterItem, where=Mock(conditional=1), content=2), 3),
        (Mock(spec=BuildNumberingWindowItem, over=[1], order_by=[Mock(expr=2)]), 3),
        ([1, 2], 3),
    ],
)
def test_an_expression_is_sized_by_its_terms(expression: object, terms: int):
    node = literal_node(expression)
    assert node.terms == terms
    assert node.used_map() == {}


def test_a_materialized_alias_is_not_read_again():
    (orders,) = ctes("select order_id, amount;")
    amount = next(c for c in orders.output_columns if c.address == "local.amount")
    node = ReadNode()
    ReadResolver(probe()).expr(node, amount, orders, aliases={amount.address})
    assert node.used_map() == {}


def test_an_override_bypasses_the_concept_memo():
    (orders,) = ctes("select order_id, amount;")
    amount = next(c for c in orders.output_columns if c.address == "local.amount")
    resolver = ReadResolver(probe())
    assert resolver.choice(amount, orders, False, frozenset({"local.x"})) == (
        amount,
        False,
    )
    assert not resolver._concepts


def test_a_strict_invalid_alias_is_unresolvable():
    (orders,) = ctes("select order_id, amount;")
    resolver = ReadResolver(probe())
    resolver._alias(ReadNode(), orders, f"{INVALID_ALIAS_PREFIX}: gone", False)
    with pytest.raises(Unresolvable):
        resolver._alias(ReadNode(), orders, f"{INVALID_ALIAS_PREFIX}: gone", True)


def test_a_semi_join_rendered_in_place_reads_its_source():
    (orders,) = ctes("select order_id, amount;")
    node = ReadNode()
    semi = Mock(spec=SemiJoinFilter, keys=[], source=orders)
    resolver = ReadResolver(probe())
    resolver._semi_join(node, orders, semi)
    assert node.used_map() == resolver.cte(orders).used_map()


def test_an_expression_membership_needs_existence_sources():
    (orders,) = ctes("select order_id, amount;")
    amount = next(c for c in orders.output_columns if c.address == "local.amount")
    resolver = ReadResolver(probe())
    constant = Mock(spec=BuildFunction, concept_arguments=[])
    local = Mock(spec=BuildFunction, concept_arguments=[amount])
    assert not resolver._expression_membership(ReadNode(), constant, orders, False)
    assert not resolver._expression_membership(ReadNode(), local, orders, False)


def source_cte(
    existence: dict[str, list[str]], parents: list[Mock] | None = None
) -> Mock:
    return Mock(
        spec=CTE,
        existence_source_map=existence,
        source_map={},
        parent_ctes=parents or [],
    )


def test_a_tuple_reads_one_existence_source():
    (orders,) = ctes("select order_id, amount;")
    pair = [
        c
        for c in orders.output_columns
        if c.address in ("local.order_id", "local.amount")
    ]
    split = {"local.order_id": ["a"], "local.amount": ["b"]}
    carrier = Mock(output_columns=pair)
    carrier.name = "carrier"
    assert common_existence_source(pair, None) is None
    assert common_existence_source(pair, source_cte({})) is None
    assert common_existence_source([], source_cte({})) is None
    assert common_existence_source(pair, source_cte(split)) is None
    assert common_existence_source(pair, source_cte(split, [carrier])) == "carrier"


def test_a_union_with_no_local_arm_and_a_missing_existence_source():
    (orders,) = ctes("select order_id, amount;")
    assert union_arm(Mock(spec=BuildFunction, arguments=[]), orders) is None
    assert ExistenceSource(target=None).from_clause is None


def test_a_union_arm_is_bare_unless_it_is_cast():
    (orders,) = ctes("select order_id, amount;")
    amount = next(c for c in orders.output_columns if c.address == "local.amount")
    resolver = ReadResolver(probe())
    lineage = Mock(spec=BuildFunction, arguments=[amount])
    plain = ReadNode(concept=amount)
    resolver._union_arm(plain, lineage, orders)
    assert plain.bare is not None
    cast = ReadNode(concept=Mock(spec=BuildConcept, datatype=DataType.INTEGER))
    resolver._union_arm(cast, lineage, orders)
    assert cast.bare is None and cast.used_map() == plain.used_map()
    absent = ReadNode(concept=amount)
    resolver._union_arm(absent, Mock(spec=BuildFunction, arguments=[]), orders)
    assert absent.used_map() == {}


def test_a_parenthesized_argument_is_not_bare(monkeypatch: pytest.MonkeyPatch):
    (orders,) = ctes("select order_id, amount, amount + 1 as plus;")
    amount = next(c for c in orders.output_columns if c.address == "local.amount")
    plus = next(c for c in orders.output_columns if c.address == "local.plus")
    resolver = ReadResolver(probe())
    monkeypatch.setattr(
        resolver.dialect, "_function_template", lambda e, cte: lambda x, types: x[0]
    )
    monkeypatch.setattr(read_resolution, "_aggregate_collapses", lambda cte, e: True)
    monkeypatch.setattr(
        read_resolution, "_aggregate_operator", lambda cte, c, z: FunctionType.SUM
    )
    for argument, bare in ((amount, True), (plus, False)):
        function = Mock(
            spec=BuildFunction, arguments=[argument], operator=FunctionType.MULTIPLY
        )
        node = ReadNode()
        resolver._function_lineage(node, function, orders, False)
        assert (node.bare is not None) is bare
        wrapper = Mock(spec=BuildAggregateWrapper, function=function)
        node = ReadNode()
        resolver._aggregate(node, Mock(spec=BuildConcept, lineage=wrapper), orders)
        assert (node.bare is not None) is bare
