"""A default such as `coalesce(weight, 1)` is read on every line a filter tests,
including one naming no supplier."""

import pytest

from trilogy import Dialects

LINES = """
key line_id int;
property line_id.qty int;
key supplier_id int;
property supplier_id.weight int;
property supplier_id.kind string;
auto v <- coalesce(weight, 1);
"""


NORMALISED = """
datasource lines (line_id, supplier_id: ?supplier_id, qty) grain (line_id)
query '''select * from (values (1, 7, 5), (2, 7, 5), (3, 8, 5), (4, 7, 2),
(5, null, 5), (6, null, 5)) t(line_id, supplier_id, qty)''';
datasource suppliers (supplier_id{bind}, weight: ?weight, kind) grain (supplier_id)
query '''select * from (values (7, 10, 'e'), (8, null, 'f'))
t(supplier_id, weight, kind)''';
"""


MODELS = {
    "complete": LINES + NORMALISED.format(bind=""),
    "partial": LINES + NORMALISED.format(bind=": ~supplier_id"),
    "denormalised": LINES
    + """
datasource lines (line_id, supplier_id: ?supplier_id, qty, weight: ?weight,
kind: ?kind) grain (line_id)
query '''select * from (values (1, 7, 5, 10, 'e'), (2, 7, 5, 10, 'e'),
(3, 8, 5, null, 'f'), (4, 7, 2, 10, 'e'), (5, null, 5, null, null),
(6, null, 5, null, null)) t(line_id, supplier_id, qty, weight, kind)''';
""",
}


SPLIT_SUPPLIERS = (
    LINES.replace("kind string", "kind enum<string>['big', 'small']") + """
datasource lines (line_id, supplier_id: ?supplier_id) grain (line_id)
query '''select * from (values (1, 7), (2, 8), (3, null)) t(line_id, supplier_id)''';
partial datasource big (supplier_id, weight: ?weight, kind) grain (supplier_id)
complete where kind = 'big'
query '''select 7 as supplier_id, 10 as weight, 'big' as kind''';
partial datasource small (supplier_id, weight: ?weight, kind) grain (supplier_id)
complete where kind = 'small'
query '''select 8 as supplier_id, null::int as weight, 'small' as kind''';
"""
)


def _run(model: str, query: str) -> tuple[str, list[tuple]]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(SPLIT_SUPPLIERS if model == "split" else MODELS[model])
    sql = executor.generate_sql(query)[-1]
    rows = [tuple(r) for r in executor.execute_text(query)[-1].fetchall()]
    return sql, sorted(rows, key=str)


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
@pytest.mark.parametrize(
    "where,kept",
    [
        ("{v} > 0", [1, 2, 3, 4, 5, 6]),
        ("{v} is not null", [1, 2, 3, 4, 5, 6]),
        ("{v} + 1 > 1", [1, 2, 3, 4, 5, 6]),
        ("{v} = 1", [3, 5, 6]),
        ("{v} > 5", [1, 2, 4]),
        ("not {v} > 5", [3, 5, 6]),
        ("{v} > 0 and qty = 5", [1, 2, 3, 5, 6]),
        ("{v} = 1 or qty = 2", [3, 4, 5, 6]),
    ],
)
def test_a_filter_on_the_default_reads_it_on_every_line(
    model: str, value: str, where: str, kept: list[int]
) -> None:
    joins = 0 if model == "denormalised" else 1
    lines = {1: (7, 10), 2: (7, 10), 3: (8, 1), 4: (7, 10), 5: (None, 1), 6: (None, 1)}
    condition = where.format(v=value)
    for shown in ("line_id", "line_id, v", "line_id, supplier_id, v + 0 as w"):
        sql, rows = _run(model, f"where {condition} select {shown};")
        expected = {
            "line_id": [(i,) for i in kept],
            "line_id, v": [(i, lines[i][1]) for i in kept],
        }.get(shown, [(i, *lines[i]) for i in kept])
        assert rows == expected, sql
        assert sql.count("JOIN") == joins, sql


@pytest.mark.parametrize("model", ["complete", "partial"])
def test_a_filter_on_the_default_joins_the_suppliers_once(model: str) -> None:
    sql, rows = _run(model, "where v > 5 select qty;")
    assert rows == [(2,), (5,)], sql
    assert sql.count("JOIN") == 1, sql


def test_a_filter_on_the_default_reads_the_suppliers_alone() -> None:
    sql, rows = _run("complete", "where v > 0 select supplier_id, v;")
    assert rows == [(7, 10), (8, 1)], sql
    assert "JOIN" not in sql, sql


@pytest.mark.parametrize("model", ["complete", "partial"])
def test_a_renamed_default_beside_its_total_repeats_no_line(model: str) -> None:
    sql, rows = _run(
        model,
        "where v > 0 select line_id, v as w, sum(v) by supplier_id as m;",
    )
    assert [r[:2] for r in rows] == [(1, 10), (2, 10), (3, 1), (4, 10), (5, 1), (6, 1)]
    assert [r[2] for r in rows[:4]] == [10, 10, 1, 10], sql


@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
def test_a_filter_on_the_default_over_split_suppliers(value: str) -> None:
    sql, rows = _run("split", f"where {value} > 0 select line_id, v;")
    assert rows == [(1, 10), (2, 1), (3, 1)], sql


TOTALS = """
auto n <- count(line_id);
auto q <- sum(qty);
"""


SUMMARY = """
datasource summary (supplier_id: ?supplier_id, n, q{weight}) grain (supplier_id)
query '''select a as supplier_id, b as n, c as q, d as weight from
(values (7, 3, 12, 10), (8, 1, 5, null), (null, 2, 10, null)) summary_rows(a, b, c, d)
''';
"""


@pytest.mark.parametrize("weight", ["", ", weight: ?weight"])
@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
@pytest.mark.parametrize(
    "query,expected",
    [
        ("select sum(qty ? {v} = 1) as m, sum(qty) as t;", [(15, 27)]),
        ("select sum(qty ? {v} = 10) as m, sum(qty) as t;", [(12, 27)]),
        ("where {v} = 1 select sum(qty) as m;", [(15,)]),
        ("where {v} = 10 select count(line_id) as m;", [(3,)]),
        ("where {v} = 1 select supplier_id, sum(qty) as m;", [(8, 5), (None, 10)]),
        ("where v = 10 select {v} as g, sum(qty) as m;", [(10, 12)]),
        ("where v > 0 select {v} as g, sum(qty) as m;", [(1, 15), (10, 12)]),
    ],
)
def test_a_summary_answers_a_filter_on_the_default(
    query: str, expected: list[tuple], value: str, weight: str
) -> None:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODELS["complete"] + TOTALS + SUMMARY.format(weight=weight))
    text = query.format(v=value)
    sql = executor.generate_sql(text)[-1]
    rows = [tuple(r) for r in executor.execute_text(text)[-1].fetchall()]
    assert sorted(rows, key=str) == expected, sql
    assert "summary_rows" in sql, sql
    assert sql.count("JOIN") <= 1, sql


@pytest.mark.parametrize("model", MODELS)
def test_a_filtered_default_shown_under_another_name_is_joined_once(
    model: str,
) -> None:
    sql, rows = _run(model, "where v = 10 select line_id, v as g;")
    assert rows == [(1, 10), (2, 10), (4, 10)], sql
    assert sql.count("JOIN") == (model != "denormalised"), sql


@pytest.mark.parametrize(
    "query,expected",
    [
        ("where supplier_id is not null select line_id, v;", [(1, 10), (2, 1)]),
        ("where supplier_id = 7 select line_id, v;", [(1, 10)]),
    ],
)
def test_an_arm_read_beside_its_union_keeps_the_unions_columns(
    query: str, expected: list[tuple]
) -> None:
    sql, rows = _run("split", query)
    assert rows == expected, sql
