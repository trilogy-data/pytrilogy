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

# Regions 7 and 8 hold no city, city 2 no region, and tree 3 stands in no city.
SPARSE_TREES = (
    TREES.replace("(7,70),(8,80),(9,90)", "(5,71),(6,71),(7,70),(8,80)")
    .replace(
        "(1,10,7),(2,1,7),(3,20,8),(4,6,null),(5,1,7),(6,1,null)",
        "(1,16,5),(2,2,null),(3,2,5),(4,20,6)",
    )
    .replace(
        "(1,200,1),(2,5,1),(3,300,2),(4,7,null)",
        "(1,7,1),(2,300,2),(3,260,null),(4,7,1)",
    )
)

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


def _joins(query: str) -> int:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(TREES)
    return executor.generate_sql(query)[-1].count("JOIN ")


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
        pytest.param(
            "count(tree) by region > 1 or pop > 15",
            "city, count(tree) as r, count(tree) by climate as t",
            [(1, 2, 3), (2, 1, 3), (3, 0, 0), (5, 0, 3)],
            id="region_gate_or_a_city_column",
        ),
        pytest.param(
            "count(tree) by city = 1 or pop > 15",
            "city, count(tree) as r, sum(x) by region as t",
            [(2, 1, 300), (3, 0, None), (None, 1, 7)],
            id="cityless_tree_passed_its_gate",
        ),
        pytest.param(
            "count(tree) by pop > 0",
            "city, sum(x) as r, count(tree) by region as t",
            [(1, 205, 3), (2, 300, 3), (5, None, 3), (6, None, 1), (None, 7, 1)],
            id="cityless_tree_reads_the_null_pop_gate",
        ),
        pytest.param(
            "count(tree) by pop > 0 or max(x) by pop > 250",
            "climate, sum(x) as r",
            [(70, 505), (None, 7)],
            id="cityless_region_reads_no_pop_gate",
        ),
        pytest.param(
            "count(tree) by region > 1 and count(tree) by city < 2",
            "city, count(tree) as r, count(tree) by region as t",
            [(2, 1, 1), (5, 0, 1)],
            id="finer_gate_filters_the_coarser_total",
        ),
        pytest.param(
            "1 = 1",
            "city, sum(x) as r, sum(x) by climate as t",
            [
                (1, 205, 505),
                (2, 300, 505),
                (3, None, None),
                (4, None, 7),
                (5, None, 505),
                (6, None, 7),
                (None, 7, 7),
                (None, None, None),
            ],
            id="a_constant_gate_changes_nothing",
        ),
        pytest.param(
            "count(tree) by city < 3",
            "pop, region, max(x) as r, count(tree) by region as t",
            [
                (1, 7, 300, 3),
                (1, None, None, 1),
                (6, None, None, 1),
                (10, 7, 200, 3),
                (20, 8, None, 0),
                (None, 9, None, 0),
                (None, None, 7, 1),
            ],
            id="one_relation_joined_in_two_orders",
        ),
        pytest.param(
            "x > 6 and max(x) by pop = 7",
            "climate, count(tree) as r",
            [(None, 1)],
            id="null_group_of_a_gate_beside_a_row_filter",
        ),
        pytest.param(
            "city > 1 and count(tree) by climate = 1",
            "pop, max(x) as r",
            [(1, None), (6, None)],
            id="null_group_of_a_gate_over_more_tables",
        ),
        pytest.param(
            "sum(x) by climate = 7",
            "climate, count(tree) as r, max(x) by region as t",
            [(None, 1, 7)],
            id="null_group_on_one_key_of_two",
        ),
        pytest.param(
            "count(tree) by region = 1",
            "city, sum(x) as r, sum(x) by * as t",
            [(4, None, 7), (6, None, 7), (None, 7, 7)],
            id="empty_city_beside_a_grand_total",
        ),
        pytest.param(
            "count(tree) by region < 3",
            "city, sum(x) as r, count(tree) by * as t",
            [(3, None, 1), (4, None, 1), (6, None, 1), (None, 7, 1)],
            id="empty_city_of_an_empty_region_beside_a_grand_total",
        ),
        pytest.param(
            "count(tree) by climate = 3 or max(x) by city < 300",
            "city, sum(x) as r, count(tree) by * as t",
            [(1, 205, 4), (2, 300, 4), (5, None, 4), (None, 7, 4)],
            id="empty_city_passes_by_its_climate_beside_a_grand_total",
        ),
        pytest.param(
            "max(x) by climate < 300",
            "region, max(x) as r, max(x) by city as t, count(tree) by region as u",
            [(None, 7, 7, 1), (None, None, None, 1)],
            id="empty_city_of_no_region_beside_its_regions_count",
        ),
        pytest.param(
            "count(tree) by * < 6 and (count(tree) by city >= min(x) by * or pop > 5)",
            "region, sum(x) as r, max(x) by climate as t",
            [(7, 205, 200), (8, None, None), (None, None, None)],
            id="grand_totals_two_gates_share",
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


@pytest.mark.parametrize(
    "query,joins,expected",
    [
        pytest.param(
            "where pop > 1 and max(x) by pop < 300 "
            "select pop, sum(x) as r, count(tree) by * as t;",
            4,
            [(10, 205, 2)],
            id="gate_joins_the_one_stream",
        ),
        pytest.param(
            "select city, pop, max(x) as r, max(x) by pop as t;",
            2,
            [
                (1, 10, 200, 200),
                (2, 1, 300, 300),
                (3, 20, None, None),
                (4, 6, None, None),
                (5, 1, None, 300),
                (6, 1, None, 300),
                (None, None, 7, 7),
            ],
            id="subtotal_reads_the_finer_grouping",
        ),
        pytest.param(
            "where count(tree) by city = 1 or pop > 15 "
            "select city, sum(x) as r, sum(x) by pop as t;",
            3,
            [(2, 300, 300), (3, None, None), (None, 7, 7)],
            id="gate_joins_below_the_finer_grouping_alone",
        ),
        pytest.param(
            "where max(x) by city >= 200 select pop, city, max(x) as r;",
            1,
            [(1, 2, 300), (10, 1, 200)],
            id="gate_at_the_grain_shown_joins_no_rows",
        ),
        pytest.param(
            "where max(x) by city >= 200 select pop, city, count(tree) as r;",
            2,
            [(1, 2, 1), (10, 1, 2)],
            id="count_at_the_gates_grain_reads_the_gated_rows",
        ),
        pytest.param(
            "where max(x) by city < 300 "
            "select climate, max(x) as r, count(tree) by * as t;",
            4,
            [(70, 200, 3), (None, 7, 3)],
            id="grouping_past_the_regions_source_forks_no_stream",
        ),
    ],
)
def test_joins(query: str, joins: int, expected: list[tuple]) -> None:
    assert _joins(query) == joins
    assert _rows(TREES, query) == expected


@pytest.mark.parametrize(
    "query,expected",
    [
        pytest.param(
            "where count(tree) by pop < 3 select city;",
            [(1,), (2,), (3,), (4,), (5,), (6,)],
            id="a_gates_key_is_not_the_rows",
        ),
        pytest.param(
            "where count(tree) by city = 1 "
            "select region, sum(x) by climate as t, count(tree) by * as u;",
            [(7, 300, 2), (None, 7, 2)],
            id="region_shown_beside_its_subtotal",
        ),
        pytest.param(
            "where sum(x) by pop < 300 or x < 250 select climate, sum(x) as r;",
            [(70, 205), (None, 7)],
            id="region_of_no_city_is_not_the_tree_of_no_city",
        ),
    ],
)
def test_region_keeps_its_own_rows(query: str, expected: list[tuple]) -> None:
    assert _rows(TREES, query) == expected


@pytest.mark.parametrize(
    "where,select,expected",
    [
        pytest.param(
            "max(x) by city < 300 or count(tree) by city > 0",
            "region, max(x) as r, count(tree) by climate as t, sum(x) by region as u",
            [(5, 7, 2, 14), (None, 300, 2, 560)],
            id="two_totals_beside_the_rows",
        ),
        pytest.param(
            "max(x) by city = 7 or sum(x) by pop < 300",
            "region, climate, max(x) as r, max(x) by climate as t",
            [(5, 71, 7, 7), (None, None, 260, 260)],
            id="climate_carried_through_the_shared_rows",
        ),
        pytest.param(
            "count(tree) by region = 3 or max(x) by climate > 250",
            "pop, sum(x) by region as t, max(x) by * as u",
            [(2, 560, 300), (None, 560, 300)],
            id="regions_on_the_scan_beside_the_city_domain",
        ),
        pytest.param(
            "count(tree) by climate > 1",
            "pop, count(tree) as r, max(x) by climate as t, count(tree) by pop as u",
            [
                (2, 0, 7, 1),
                (2, 1, 300, 1),
                (16, 2, 7, 2),
                (20, 0, 7, 0),
                (None, 1, 300, 1),
            ],
            id="totals_keyed_apart",
        ),
        pytest.param(
            "sum(x) by region < 300 or sum(x) by region = 7",
            "pop, sum(x) as r, max(x) by city as t, count(tree) by pop as u",
            [(2, None, None, 0), (16, 14, 7, 2)],
            id="a_total_finer_than_the_select",
        ),
        pytest.param(
            "count(tree) by pop = 1 or count(tree) by * = 3",
            "climate, sum(x) by region as t, max(x) by * as u",
            [(71, None, 300), (None, 560, 300)],
            id="gate_on_a_key_the_select_lacks",
        ),
        pytest.param(
            "max(x) by * > 6 and count(tree) by region > 1",
            "climate, count(tree) as r, max(x) by pop as t, count(tree) by climate as u",
            [(71, 0, 300, 2), (71, 2, 7, 2), (None, 1, 260, 2), (None, 1, 300, 2)],
            id="empty_city_keeps_its_pops_total",
        ),
    ],
)
def test_totals_share_the_passing_rows(
    where: str, select: str, expected: list[tuple]
) -> None:
    assert _rows(SPARSE_TREES, f"where {where} select {select};") == expected


# Only cities 3 to 5 (region 6) and 1 and 2 (region 7) stand in a region, and no
# tree stands in a city: regions 5 and 8 count no tree by `pop`, not the three
# trees of no city.
UNPLANTED_TREES = (
    TREES.replace("(7,70),(8,80),(9,90)", "(5,71),(6,80),(7,80),(8,71)")
    .replace(
        "(1,10,7),(2,1,7),(3,20,8),(4,6,null),(5,1,7),(6,1,null)",
        "(1,16,7),(2,2,7),(3,1,6),(4,1,6),(5,2,6)",
    )
    .replace(
        "(1,200,1),(2,5,1),(3,300,2),(4,7,null)",
        "(1,1,null),(2,1,null),(3,300,null)",
    )
)


@pytest.mark.parametrize(
    "query,expected",
    [
        (
            (
                "where count(tree) by pop < 3 select region, max(x) as big, "
                "count(tree) by pop as beside, count(tree) by region as n;"
            ),
            [(5, None, 0, 0), (6, None, 0, 0), (7, None, 0, 0), (8, None, 0, 0)],
        ),
        (
            (
                "where sum(x) by city > 6 or pop > 15 select region, sum(x) as total, "
                "count(tree) by climate as n;"
            ),
            [(7, None, 0), (None, 302, 3)],
        ),
        (
            (
                "where sum(x) by city > 6 or pop > 15 select city, count(tree) as n, "
                "sum(x) by region as total;"
            ),
            [(1, 0, None), (None, 3, 302)],
        ),
    ],
)
def test_no_region_the_where_never_met(query: str, expected: list[tuple]) -> None:
    assert _rows(UNPLANTED_TREES, query) == expected
