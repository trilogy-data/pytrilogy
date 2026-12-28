"""A subtotal beside a finer total, under a WHERE that reads an aggregate or a
nullable fact column. Tree 4 stands in no city, city 4 and 6 in no region, and
no tree stands in cities 3 to 6."""

import pytest

from trilogy import Dialects

TREES = """
key region int;
property region.climate int;
key city int;
property city.pop int;
key tree int;
property tree.x int;

datasource regions (region: region, climate: climate)
grain (region)
query '''select * from (values (7,70),(8,80),(9,90)) as t(region, climate)''';

datasource cities (city: city, pop: pop, region: ~?region)
grain (city)
query '''select * from (values (1,10,7),(2,1,7),(3,20,8),(4,6,null),(5,1,7),(6,1,null))
    as t(city, pop, region)''';

datasource trees (tree: tree, x: x, city: ~?city)
grain (tree)
query '''select * from (values (1,200,1),(2,5,1),(3,300,2),(4,7,null)) as t(tree, x, city)''';
"""

SALES = """
key item int;
property item.price int;
key sale int;
property sale.qty int;

datasource items (item: item, price: price)
grain (item)
query '''select * from (values (1,10),(2,20),(3,30)) as t(item, price)''';

datasource sales (sale: sale, item: ~item, qty: qty)
grain (sale)
query '''select * from (values (1,1,5),(2,1,2),(3,2,null)) as t(sale, item, qty)''';
"""


def _rows(model: str, query: str) -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(model)
    rows = [tuple(row) for row in executor.execute_text(query)[-1].fetchall()]
    return sorted(rows, key=lambda row: [(v is None, v) for v in row])


@pytest.mark.parametrize(
    "where,select,expected",
    [
        pytest.param(
            "x > 250 or pop > 15",
            "city, count(tree) as r, count(tree) by pop as t",
            [(2, 1, 1), (3, 0, 0)],
            id="rejected_cities_stay_out",
        ),
        pytest.param(
            "x > 0",
            "city, count(tree) as r, count(tree) by region as t",
            [(1, 2, 3), (2, 1, 3), (None, 1, 1)],
            id="subtotal_key_off_the_select",
        ),
        pytest.param(
            "count(tree) by city = 1",
            "region, sum(x) as r, sum(x) by climate as t",
            [(7, 300, 300), (None, 7, 7)],
            id="two_step_subtotal_key",
        ),
        pytest.param(
            "count(tree) by city = 1",
            "city, max(x) as r, count(tree) by climate as t",
            [(2, 300, 1), (None, 7, 1)],
            id="gate_beside_a_climate_total",
        ),
        pytest.param(
            "count(tree) by city = 1",
            "city, sum(x) as r, sum(x) by pop as t",
            [(2, 300, 300), (None, 7, 7)],
            id="cityless_tree_pairs_its_subtotal",
        ),
        pytest.param(
            "count(tree) by city = 1 or pop > 15",
            "city, sum(x) as r, sum(x) by pop as t",
            [(2, 300, 300), (3, None, None), (None, 7, 7)],
            id="cityless_sum_feeds_its_subtotal",
        ),
    ],
)
def test_subtotal(where: str, select: str, expected: list[tuple]) -> None:
    assert _rows(TREES, f"where {where} select {select};") == expected


@pytest.mark.parametrize(
    "where,select,expected",
    [
        pytest.param(
            "sum(coalesce(qty, 9)) by item > 8",
            "price",
            [(20,), (30,)],
            id="fallback_total_over_the_domain",
        ),
        pytest.param(
            "sum(coalesce(qty, 9)) by item < 8 or price > 25",
            "price",
            [(10,), (30,)],
            id="or_reads_price_off_the_items",
        ),
        pytest.param(
            "sum(coalesce(qty, 9)) by item > 1 and price > 15",
            "price",
            [(20,), (30,)],
            id="and_price",
        ),
    ],
)
def test_aggregate_gate(where: str, select: str, expected: list[tuple]) -> None:
    assert _rows(SALES, f"where {where} select {select};") == expected
