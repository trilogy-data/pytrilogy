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
@pytest.mark.parametrize(
    "aggregate,expected",
    [
        ("sum(coalesce(weight, 1))", 11),
        ("sum(case when weight is null then 1 else 0 end)", 1),
        ("count(case when weight is null then 0 else 1 end)", 2),
        ("min(case when weight is not null then weight else 0 end)", 0),
        ("sum(case when weight in (10, 11) then 0 else 3 end)", 3),
        ("sum(case when weight > 3 or weight is not null then 1 else 0 end)", 1),
        ("sum(coalesce(weight, 0))", 10),
        ("sum(coalesce(weight, 1) + 1)", 13),
        ("sum(v + 1)", 13),
        ("sum(weight)", 10),
        ("sum(v ? qty = 5)", 11),
    ],
)
def test_a_total_defaults_members_alone(
    model: str, aggregate: str, expected: int
) -> None:
    sql, rows = _run(model, f"where qty = 5 select {aggregate} as m;")
    assert rows == [(expected,)], sql
    joins = 0 if model == "denormalised" and "?" not in aggregate else 1
    assert sql.count("JOIN") == joins, sql


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
@pytest.mark.parametrize(
    "select,expected",
    [
        ("sum({v}) as m, count({v}) as c", [(11, 2)]),
        ("sum({v}) as m, avg({v}) as c", [(11, 5.5)]),
        ("sum({v}) as m, count(line_id) as c", [(11, 5)]),
        ("supplier_id, sum({v}) as m", [(7, 10), (8, 1), (None, None)]),
        ("supplier_id, count({v}) as m", [(7, 1), (8, 1), (None, 0)]),
        (
            "supplier_id, sum({v}) as m, sum(qty) as q",
            [(7, 10, 10), (8, 1, 5), (None, None, 10)],
        ),
        ("qty, sum({v}) as m", [(5, 12)]),
    ],
)
def test_groups(model: str, value: str, select: str, expected: list[tuple]) -> None:
    sql, rows = _run(model, f"where qty = 5 select {select.format(v=value)};")
    assert rows == expected, sql


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
@pytest.mark.parametrize("shown", ["{v}", "{v} + 0"])
def test_a_shown_default_is_summed(model: str, value: str, shown: str) -> None:
    select = f"supplier_id, {shown} as w, sum({{v}}) as m".format(v=value)
    sql, rows = _run(model, f"where qty = 5 select {select};")
    assert rows == [(7, 10, 10), (8, 1, 1), (None, 1, 1)], sql


def test_an_inline_value_plans_as_a_named_one() -> None:
    query = "where qty = 5 select supplier_id, sum({}) as m, sum(qty) as q;"
    inline, _ = _run("complete", query.format("coalesce(weight, 1)"))
    named, _ = _run("complete", query.format("v"))
    assert inline.count("SELECT") == named.count("SELECT") == 5
    assert inline.count("JOIN") == named.count("JOIN") == 2


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("where", ["", "where qty = 5 "])
@pytest.mark.parametrize("named", [True, False])
@pytest.mark.parametrize(
    "value,aggregate,expected",
    [
        ("concat(kind, 'x')", "count", 2),
        ("kind is null", "count", 2),
        ("case kind when 'e' then 1 else 5 end", "sum", 6),
        ("greatest(weight, 1)", "sum", 11),
    ],
)
def test_a_function_skipping_nulls_defaults_members_alone(
    model: str, where: str, named: bool, value: str, aggregate: str, expected: int
) -> None:
    define = f"auto g <- {value}; " if named else ""
    argument = "g" if named else value
    sql, rows = _run(model, f"{define}{where}select {aggregate}({argument}) as m;")
    assert rows == [(expected,)], sql


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("where", ["", "where qty > 0 "])
def test_a_line_value_beside_a_member_value(model: str, where: str) -> None:
    sql, rows = _run(
        model, f"{where}select supplier_id, sum(v) as m, sum(v * qty) as n;"
    )
    assert rows == [(7, 10, 120), (8, 1, 5), (None, None, 10)], sql
    assert sql.count("JOIN") == (1 if model == "denormalised" else 2), sql


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize(
    "where,joins",
    [
        ("weight > 3", 0),
        ("kind = 'e'", 0),
        ("kind = 'e' and qty = 5", 1),
    ],
)
def test_a_filter_proving_the_member_adds_no_join(
    model: str, where: str, joins: int
) -> None:
    sql, rows = _run(model, f"where {where} select supplier_id, sum(v) as m;")
    assert rows == [(7, 10)], sql
    assert sql.count("JOIN") == (0 if model == "denormalised" else joins), sql


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("beside", ["sum(1)", "count(coalesce(supplier_id, 0))"])
def test_a_sibling_keeps_the_group_naming_no_member(model: str, beside: str) -> None:
    sql, rows = _run(
        model, f"where qty = 5 select supplier_id, sum(v) as m, {beside} as n;"
    )
    assert rows == [(7, 10, 1), (8, 1, 1), (None, None, 1)], sql


def test_a_total_off_a_whole_lookup_reads_the_lines_once() -> None:
    sql, rows = _run("complete", "select supplier_id, sum(v) as m, sum(qty) as q;")
    assert rows == [(7, 10, 12), (8, 1, 5), (None, None, 10)], sql
    assert sql.count("JOIN") == 1, sql


@pytest.mark.parametrize("model", MODELS)
def test_a_value_inside_an_argument(model: str) -> None:
    sql, rows = _run(model, "where qty = 5 select sum(v * qty) as m;")
    assert rows == [(115,)], sql


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize(
    "value,expected",
    [
        ("coalesce(weight, qty)", [(7, 20, 10), (8, 5, 5), (None, 10, 10)]),
        ("v * qty", [(7, 100, 10), (8, 5, 5), (None, 10, 10)]),
        ("coalesce(weight, 0) + qty", [(7, 30, 10), (8, 5, 5), (None, 10, 10)]),
    ],
)
def test_a_value_of_the_line_repeats_no_row(
    model: str, value: str, expected: list[tuple]
) -> None:
    query = f"where qty = 5 select supplier_id, sum({value}) as m, sum(qty) as q;"
    sql, rows = _run(model, query)
    assert rows == expected, sql


@pytest.mark.parametrize(
    "select,expected",
    [
        ("sum(v) as m", [(12,)]),
        ("supplier_id, sum(v) as m", [(7, 10), (8, 1), (9, 1), (None, None)]),
    ],
)
def test_a_member_its_table_lacks_takes_the_default(
    monkeypatch: pytest.MonkeyPatch, select: str, expected: list[tuple]
) -> None:
    lines = MODELS["partial"].replace("(6, null, 5)", "(6, null, 5), (7, 9, 5)")
    monkeypatch.setitem(MODELS, "lacking", lines)
    sql, rows = _run("lacking", f"where qty = 5 select {select};")
    assert rows == expected, sql


NULL_GROUP_READS = [
    ("sum({v}) as m", (None,)),
    ("sum({v}) as m, sum(v + 2) as k", (None, None)),
    ("count({v}) as m", (0,)),
    ("sum({v}) as m, count(line_id) as c", (None, 2)),
    ("sum({v}) as m, max(line_id) as c, sum(v ? qty = 5) as k", (None, 6, None)),
]


@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
@pytest.mark.parametrize("select,absent", NULL_GROUP_READS)
@pytest.mark.parametrize("model", ["partial", "denormalised"])
def test_an_unfiltered_group_keeps_its_null_group(
    model: str, select: str, absent: tuple, value: str
) -> None:
    sql, rows = _run(model, f"select supplier_id, {select.format(v=value)};")
    assert [r[0] for r in rows] == [7, 8, None], sql
    assert rows[-1][1:] == absent, sql


@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
@pytest.mark.parametrize("select,absent", NULL_GROUP_READS)
@pytest.mark.parametrize("where", ["v > 0", "v + 1 > 1", "coalesce(weight, 1) > 0"])
@pytest.mark.parametrize("model", MODELS)
def test_a_filter_on_the_default_keeps_the_null_group(
    model: str, where: str, select: str, absent: tuple, value: str
) -> None:
    query = f"where qty > 0 and {where} select supplier_id, {select.format(v=value)};"
    sql, rows = _run(model, query)
    assert [r[0] for r in rows] == [7, 8, None], sql
    assert rows[-1][1:] == absent, sql


@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
@pytest.mark.parametrize("where", ["v > 0", "v + 1 > 1", "coalesce(weight, 1) > 0"])
@pytest.mark.parametrize("model", MODELS)
def test_a_filter_on_the_default_alone_keeps_the_null_group(
    model: str, where: str, value: str
) -> None:
    sql, rows = _run(
        model, f"where {where} select supplier_id, sum({value}) as m, sum(qty) as q;"
    )
    assert rows == [(7, 10, 12), (8, 1, 5), (None, None, 10)], sql
    assert sql.count("JOIN") <= 2, sql


@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
def test_a_filtered_count_off_a_whole_lookup_reads_the_lines_once(value: str) -> None:
    sql, rows = _run("complete", f"select supplier_id, count({value} ? qty = 5) as m;")
    assert rows == [(7, 1), (8, 1), (None, 0)], sql
    assert sql.count("JOIN") == 1, sql


@pytest.mark.parametrize("model", MODELS)
def test_a_filter_on_the_default_keeps_the_lines_of_a_total(model: str) -> None:
    query = "where qty > 0 and v > 0 select sum(v) as m, count(line_id) as c;"
    sql, rows = _run(model, query)
    assert rows == [(11, 6)], sql


@pytest.mark.parametrize("model", MODELS)
def test_a_filter_the_default_fails_drops_the_null_group(model: str) -> None:
    query = "where qty > 0 and v > 5 select supplier_id, sum(v) as m;"
    sql, rows = _run(model, query)
    assert rows == [(7, 10)], sql


@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
@pytest.mark.parametrize("where", ["qty = 5", "qty = 5 and v > 0"])
@pytest.mark.parametrize("model", MODELS)
def test_a_filter_reading_the_default_leaves_out_the_lines(
    model: str, where: str, value: str
) -> None:
    sql, rows = _run(model, f"where {where} select sum({value} ? v > 0) as m;")
    assert rows == [(11,)], sql
    sql, rows = _run(
        model,
        f"where {where} select supplier_id, sum({value} ? v > 0) as m,"
        f" max({value}) as x;",
    )
    assert rows == [(7, 10, 10), (8, 1, 1), (None, None, None)], sql


@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
@pytest.mark.parametrize("model", MODELS)
def test_a_finer_sibling_keeps_its_own_default(model: str, value: str) -> None:
    """`by supplier_id, qty` reads the default, `by supplier_id` does not: one
    joined source cannot carry both."""
    sql, rows = _run(
        model,
        f"where qty = 5 select supplier_id, qty, sum({value}) as m,"
        f" sum({value}) by supplier_id as k;",
    )
    assert rows == [(7, 5, 10, 10), (8, 5, 1, 1), (None, 5, 1, None)], sql


CUSTOMER_LINES = LINES + """
key customer_id int;
datasource customers (customer_id) grain (customer_id)
query '''select * from (values (1), (2), (3)) t(customer_id)''';
datasource lines (line_id, customer_id: ~customer_id, supplier_id: ?supplier_id,
weight: ?weight) grain (line_id)
query '''select * from (values (1, 1, 7, 10), (2, 1, 8, null), (3, 2, null, null),
(4, 1, null, null)) t(line_id, customer_id, supplier_id, weight)''';
"""


@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
def test_a_rollup_leaves_a_member_with_no_lines_null(value: str) -> None:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(CUSTOMER_LINES)
    query = (
        f"select *rollup((select customer_id, sum({value}) as m), customer_id)"
        " order by customer_id asc nulls last;"
    )
    rows = [tuple(r) for r in executor.execute_text(query)[-1].fetchall()]
    assert rows == [(1, 12), (2, 1), (3, None), (None, 13)]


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


@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
@pytest.mark.parametrize(
    "select,expected",
    [
        ("sum({v}) as m", [(11,)]),
        ("sum({v}) as m, count(line_id) as c", [(11, 3)]),
        ("supplier_id, sum({v}) as m", [(7, 10), (8, 1), (None, None)]),
    ],
)
def test_split_suppliers_default_members_alone(
    select: str, expected: list[tuple], value: str
) -> None:
    sql, rows = _run("split", f"where line_id < 4 select {select.format(v=value)};")
    assert rows == expected, sql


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


UNLISTED = MODELS["partial"].replace("(6, null, 5)", "(6, null, 5), (7, 9, 5)")


def _gated(model: str, gate: str) -> tuple[str, list[int]]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(model)
    query = f"where {gate} select line_id;"
    sql = executor.generate_sql(query)[-1]
    return sql, sorted(r[0] for r in executor.execute_text(query)[-1].fetchall())


@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
@pytest.mark.parametrize(
    "gate,expected,joins",
    [
        ("sum({v}) by supplier_id > 0", [1, 2, 3, 4, 7], 2),
        ("sum({v}) by supplier_id > 5", [1, 2, 4], 2),
        ("sum({v} ? qty = 5) by supplier_id > 0", [1, 2, 3, 4, 7], 2),
        ("count({v}) by supplier_id > 0", [1, 2, 3, 4, 7], 2),
        ("count({v}) by supplier_id = 0", [5, 6], 3),
        ("sum({v}) by supplier_id is null", [5, 6], 3),
        ("sum({v}) by supplier_id > 0 and sum(qty) by qty > 5", [1, 2, 3, 7], 4),
        (
            "(sum({v}) by supplier_id > 0 or sum(qty) by supplier_id > 5)",
            [1, 2, 3, 4, 5, 6, 7],
            3,
        ),
    ],
)
def test_a_gate_defaults_a_member_its_table_lacks(
    value: str, gate: str, expected: list[int], joins: int
) -> None:
    sql, lines = _gated(UNLISTED, gate.format(v=value))
    assert lines == expected, sql
    assert sql.count("JOIN") <= joins, sql


@pytest.mark.parametrize(
    "gate,expected",
    [
        ("sum(weight) by supplier_id > 0", [1, 2, 4]),
        ("sum(weight) by supplier_id is null", [3, 5, 6, 7]),
        ("count(weight) by supplier_id = 0", [3, 5, 6, 7]),
        ("sum(qty) by supplier_id > 5", [1, 2, 4, 5, 6]),
    ],
)
def test_a_gate_with_no_default_reads_the_partial_table_alone(
    gate: str, expected: list[int]
) -> None:
    sql, lines = _gated(UNLISTED, gate)
    assert lines == expected, sql
    assert sql.count("JOIN") <= 1, sql


def test_a_gate_on_a_partial_fact_key_reads_the_fact_alone() -> None:
    model = MODELS["complete"].replace("?supplier_id", "~?supplier_id")
    sql, lines = _gated(model, "sum(qty) by supplier_id > 5")
    assert lines == [1, 2, 4, 5, 6], sql
    assert sql.count("suppliers") == 0, sql


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize("value", ["v", "coalesce(weight, 1)"])
def test_a_gate_rejecting_the_null_group_spares_the_select_its_test(
    model: str, value: str
) -> None:
    sql, rows = _run(
        model,
        f"where sum({value}) by supplier_id > 0"
        f" select supplier_id, count({value} ? qty = 5) as m;",
    )
    assert rows == [(7, 1), (8, 1)], sql
    assert sql.count("JOIN") <= (3 if model == "partial" else 2), sql
    sql, rows = _run(
        model,
        f"where sum({value}) by supplier_id > 0"
        f" select supplier_id, sum({value}) as m, sum(qty) as q;",
    )
    assert rows == [(7, 10, 12), (8, 1, 5)], sql
    assert sql.count("JOIN") <= (5 if model == "partial" else 3), sql


@pytest.mark.parametrize("model", ["complete", "denormalised"])
def test_a_gate_rejecting_null_joins_back_once(model: str) -> None:
    sql, lines = _gated(MODELS[model], "sum(v) by supplier_id > 0")
    assert lines == [1, 2, 3, 4], sql
    assert sql.count("JOIN") == 1, sql
