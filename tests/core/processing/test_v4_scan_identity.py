import pytest

from trilogy import Dialects, Environment
from trilogy.core.processing.node_generators.select_helpers.datasource_nodes import (
    datasource_regroups,
)

MODEL = """
key order_id int;
key line_no int;
key supplier_id int;
property <order_id, line_no>.ship_date date;
property supplier_id.supplier_name string;
property supplier_id.weight int;
key undeclared_id int;
property undeclared_id.label string;

datasource lines (
    order_id: order_id,
    line_no: line_no,
    supplier_id: supplier_id,
    ship_date: ship_date,
)
grain (order_id, line_no)
query '''
select 1 order_id, 1 line_no, 7 supplier_id, DATE '2024-01-02' ship_date
union all select 1, 2, 7, DATE '2024-01-02'
union all select 2, 1, 8, DATE '2024-01-05'
''';

datasource suppliers (
    supplier_id: supplier_id,
    supplier_name: supplier_name,
    weight: weight,
)
grain (supplier_id)
query '''
select 7 supplier_id, 'a' supplier_name, 10 weight
union all select 8, 'b', 20
''';

datasource labels (
    undeclared_id: undeclared_id,
    label: label,
)
query '''
select 1 undeclared_id, 'x' label
''';
"""


def _regroups(datasource: str, *outputs: str) -> bool:
    env = Environment()
    env.parse(MODEL)
    build = env.materialize_for_select()
    return datasource_regroups(
        build.datasources[datasource],
        [build.concepts[f"local.{a}"] for a in outputs],
        build,
    )


def test_a_scan_without_its_source_grain_regroups():
    assert _regroups("lines", "order_id", "supplier_id")


def test_a_scan_at_its_source_grain_holds_its_rows():
    assert not _regroups("lines", "order_id", "line_no", "ship_date")
    assert not _regroups("suppliers", "supplier_id", "supplier_name")


def test_a_source_with_no_grain_regroups():
    assert _regroups("labels", "undeclared_id", "label")


def test_filter_over_a_deduped_scan_folds_into_its_aggregate():
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(MODEL)
    query = """
    auto late <- filter supplier_id where ship_date > '2024-01-03'::date;
    select order_id, count(late) -> late_suppliers order by order_id;
    """
    rows = executor.execute_text(query)[-1].fetchall()
    assert [tuple(r) for r in rows] == [(1, 0), (2, 1)]


@pytest.mark.parametrize(
    "definition, expected",
    [
        ("weight * 2", [(1, 20), (2, 40)]),
        ("filter weight where weight > 15", [(1, None), (2, 20)]),
        ("case when weight > 5 then 1 else 0 end", [(1, 1), (2, 1)]),
    ],
)
def test_a_fold_over_a_grouping_scan_reads_its_deduped_rows(definition, expected):
    """Order 1 has supplier 7 on two lines and must sum its weight once."""
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(MODEL)
    rows = executor.execute_text(f"""
    auto folded <- {definition};
    select order_id, sum(folded) -> total order by order_id;
    """)[-1].fetchall()
    assert [tuple(r) for r in rows] == expected


@pytest.mark.parametrize("definition", ["weight * 2", "filter weight where weight > 5"])
@pytest.mark.parametrize(
    "where, lines, suppliers, joins",
    [("weight > 5", 1, 1, 2), ("supplier_id > 0", 2, 1, 2)],
)
def test_a_folded_input_scans_no_table_again(
    definition, where, lines, suppliers, joins
):
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(MODEL)
    sql = executor.generate_sql(f"""
    auto folded <- {definition};
    where {where} select max(folded) -> top, count(order_id) -> orders;
    """)[-1]
    top = 40 if definition == "weight * 2" else 20
    assert [tuple(r) for r in executor.execute_raw_sql(sql).fetchall()] == [(top, 2)]
    scans = (sql.count('as "lines"'), sql.count('as "suppliers"'))
    assert (*scans, sql.count(" JOIN ")) == (lines, suppliers, joins), sql
