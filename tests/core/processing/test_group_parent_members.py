import pytest

from trilogy import Dialects, Environment
from trilogy.core.models.build.condition_null_proofs import condition_proves_non_null
from trilogy.core.models.build.factory.factory import Factory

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


def _run(model: str, query: str) -> tuple[str, list[tuple]]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODELS[model])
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


@pytest.mark.parametrize(
    "where,proven",
    [
        ("v > 0", set()),
        ("v > 5", {"local.v", "local.weight"}),
        ("coalesce(weight, 1) > 0", set()),
        ("coalesce(weight, 1) > 5", {"local.weight"}),
        ("v is not null", set()),
        ("weight > 0", {"local.weight"}),
    ],
)
def test_what_a_filter_on_a_default_proves(where: str, proven: set[str]) -> None:
    env = Environment()
    env.parse(MODELS["complete"])
    _, statements = env.parse(f"where {where} select line_id;")
    built = Factory(environment=env).build(statements[-1].where_clause).conditional
    assert condition_proves_non_null(built) == proven
