"""`ReadResolver` reads what the renderer reads, with none of its SQL."""

import pytest

from trilogy import Dialects, Environment
from trilogy.core.models.execute.cte import CTE, UnionCTE
from trilogy.dialect.base import BaseDialect
from trilogy.dialect.read_resolution import ReadNode, ReadResolver, Unresolvable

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
