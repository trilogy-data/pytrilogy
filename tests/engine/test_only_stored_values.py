"""Values a table stores without the rows they were computed from: a published
summary read alone, or a build's own output as its sort reads it back.

The value can only be read, so a query over it answers as plain SQL over the
table does, whatever the value's definition: beside a one-row value, whose
padded row otherwise takes an expression apart, and in a WHERE, which otherwise
computes its own over every row.
"""

from pathlib import Path

import duckdb
import pytest

from trilogy import Dialects, Executor
from trilogy.core.exceptions import NoDatasourceException
from trilogy.core.models.environment.environment import Environment

VALUES = """
key id int;
key kind string;
key area string;
property id.v int;
property <*>.through int;
auto measured <- count(v) by kind;
auto total <- count(id) by *;
auto area_measured <- count(v) by area;
auto tag <- case when measured >= 1 then 'some' else 'none' end;
auto filled <- coalesce(measured, 0);
auto twice <- measured * 2;
auto share <- measured / total;
auto nested <- case when tag = 'some' then upper(tag) else 'NONE' end;
auto size <- case when total >= 3 then 'big' else 'small' end;
auto level <- case
    when measured >= 2 then 'kind'
    when area_measured >= 2 then 'area'
    when total >= 3 then 'all'
    else null
end;
auto rk <- rank(kind) over (order by measured desc);
auto next_rk <- rk + 1;
auto prior <- lag(measured) over (order by kind asc);
"""
STORED = {
    "kind": "VARCHAR",
    "area": "VARCHAR",
    "tag": "VARCHAR",
    "filled": "BIGINT",
    "twice": "BIGINT",
    "share": "DOUBLE",
    "nested": "VARCHAR",
    "level": "VARCHAR",
    "measured": "BIGINT",
    "size": "VARCHAR",
    "through": "INTEGER",
    "total": "BIGINT",
    "rk": "BIGINT",
    "next_rk": "BIGINT",
    "prior": "BIGINT",
}
ROWS = """VALUES
    ('a', 'n', 'some', 2, 4, 0.5, 'SOME', 'kind', 2, 'big', 7, 4, 1, 2, NULL),
    ('b', 'n', 'none', 0, 0, 0.0, 'NONE', 'area', 0, 'big', 7, 4, 2, 3, 2),
    ('c', 's', 'none', 0, 0, 0.0, 'NONE', 'all', 0, 'big', 7, 4, 2, 3, 0)"""
ROW_VALUES = ["tag", "filled", "twice", "share", "nested"]


def _reader(*columns: str, rows: str = ROWS, grain: str = "kind") -> Executor:
    """A model whose one source is a table holding `columns`."""
    executor = Dialects.DUCK_DB.default_executor()
    typed = ", ".join(f"{name} {kind}" for name, kind in STORED.items())
    executor.execute_raw_sql(f"CREATE TABLE kinds ({typed})")
    executor.execute_raw_sql(f"INSERT INTO kinds {rows}")
    executor.parse_text(
        VALUES
        + f"root datasource kinds ({', '.join(columns)}) grain ({grain}) address kinds;"
    )
    return executor


def _check(executor: Executor, query: str, sql: str) -> None:
    expected = [tuple(r) for r in executor.execute_raw_sql(sql).fetchall()]
    assert expected
    rows = executor.execute_text(query)[-1].fetchall()
    assert sorted(tuple(r) for r in rows) == sorted(expected)


@pytest.mark.parametrize("beside", ["through", "total", "size"])
@pytest.mark.parametrize("value", ROW_VALUES)
def test_beside_a_one_row_value(value: str, beside: str) -> None:
    _check(
        _reader("kind", value, beside),
        f"select kind, {value}, {beside};",
        f"select kind, {value}, {beside} from kinds",
    )


def test_every_value_at_once() -> None:
    columns = ["kind", *ROW_VALUES, "through", "total", "size"]
    shown = ", ".join(columns)
    _check(_reader(*columns), f"select {shown};", f"select {shown} from kinds")


GATES = [
    ("tag", "tag = 'some'"),
    ("filled", "filled > 1"),
    ("twice", "twice > 1"),
    ("share", "share > 0.1"),
    ("nested", "nested = 'SOME'"),
    ("measured", "measured >= 1"),
    ("tag", "tag = 'some' or kind = 'b'"),
    ("tag", "tag = 'none' and kind = 'b'"),
]


@pytest.mark.parametrize("shown", ["kind", "kind, {value}", "kind, {value}, through"])
@pytest.mark.parametrize("value, where", GATES)
def test_in_a_where(value: str, where: str, shown: str) -> None:
    shown = shown.format(value=value)
    _check(
        _reader("kind", value, "through"),
        f"where {where} select {shown};",
        f"select {shown} from kinds where {where}",
    )


@pytest.mark.parametrize("where", ["", "where level = 'kind' "])
def test_a_case_over_counts_at_three_grains(where: str) -> None:
    shown = "kind, area, level, through"
    _check(
        _reader("kind", "area", "level", "through", grain="kind, area"),
        f"{where}select {shown};",
        f"select {shown} from kinds {where}",
    )


def test_in_a_where_under_an_aggregate() -> None:
    _check(
        _reader("kind", "tag"),
        "where tag = 'none' select count(kind) as kinds;",
        "select count(*) from kinds where tag = 'none'",
    )


MOVED_GATES = [
    ("size", "size = 'big'"),
    ("size", "size = 'big' or kind = 'b'"),
    ("total", "total = 4"),
    ("rk", "rk = 1"),
    ("rk", "rk = 2"),
    ("rk", "rk = 2 or kind = 'a'"),
    ("next_rk", "next_rk = 3"),
    ("prior", "prior = 2"),
]


@pytest.mark.parametrize("shown", ["kind", "kind, {value}", "{value}", "count(kind)"])
@pytest.mark.parametrize("value, where", MOVED_GATES)
def test_a_where_on_a_total_or_a_window(value: str, where: str, shown: str) -> None:
    """The WHERE tests the value over every row: the one stored."""
    shown = shown.format(value=value)
    _check(
        _reader("kind", value),
        f"where {where} select {shown};",
        f"select distinct {shown} from kinds where {where}",
    )


@pytest.mark.parametrize("value, where", MOVED_GATES)
def test_a_where_on_a_total_or_a_window_that_keeps_none(value: str, where: str) -> None:
    executor = _reader("kind", value, rows=f"{ROWS} LIMIT 0")
    rows = executor.execute_text(f"where {where} select kind, {value};")
    # a total is one row whatever the WHERE keeps
    assert rows[-1].fetchall() == ([(None, 0)] if value == "total" else [])


@pytest.mark.parametrize("value, where", MOVED_GATES)
def test_a_tested_value_beside_another_condition(value: str, where: str) -> None:
    _check(
        _reader("kind", "area", value),
        f"where ({where}) and area in ('n', 's') select kind, area;",
        f"select kind, area from kinds where ({where}) and area in ('n', 's')",
    )


@pytest.mark.parametrize(
    "shown", ["kind", "count(kind)", "sum(filled)", "area, sum(filled)"]
)
@pytest.mark.parametrize(
    "where",
    [
        "total = 4",
        "total = 9",
        "total = 9 or kind = 'b'",
        "filled / total > 0.3",
        "filled + 3 > total",
        "size = 'small'",
        "concat(size, kind) = 'bigb'",
    ],
)
def test_a_stored_total_filters_the_rows_an_aggregate_reads(
    where: str, shown: str
) -> None:
    executor = _reader("kind", "area", "filled", "total", "size")
    sql = f"select {shown} from kinds where {where}"
    if shown.startswith("area"):
        sql += " group by area"
    expected = [tuple(r) for r in executor.execute_raw_sql(sql).fetchall()]
    rows = executor.execute_text(f"where {where} select {shown};")[-1].fetchall()
    assert sorted(tuple(r) for r in rows) == sorted(expected)


@pytest.mark.parametrize("value, where", [g for g in MOVED_GATES if "or" not in g[1]])
def test_a_tested_value_shown_beside_an_aggregate(value: str, where: str) -> None:
    _check(
        _reader("kind", "filled", value),
        f"where {where} select kind, sum(filled) as added, {value};",
        f"select kind, filled, {value} from kinds where {where}",
    )


@pytest.mark.parametrize("value", ["size", "total"])
def test_a_gate_over_an_aggregate_and_a_stored_total(value: str) -> None:
    gate = {"size": "size = 'small'", "total": "total = 9"}[value]
    _check(
        _reader("kind", "area", "filled", value),
        f"where {gate} or sum(filled) by area > 1 select kind;",
        "select kind from kinds where area = 'n'",
    )


@pytest.mark.parametrize("value, where", MOVED_GATES)
def test_a_tested_value_beside_a_condition_on_another_table(
    value: str, where: str
) -> None:
    executor = _reader("kind", value)
    executor.execute_raw_sql("CREATE TABLE areas AS SELECT kind, area FROM kinds")
    executor.parse_text(
        "root datasource areas (kind, area) grain (kind) address areas;"
    )
    _check(
        executor,
        f"where ({where}) and area = 'n' select kind;",
        f"select kind from kinds where ({where}) and area = 'n'",
    )


def test_a_where_on_a_value_over_a_stored_window() -> None:
    _check(
        _reader("kind", "rk"),
        "where next_rk = 3 select kind;",
        "select kind from kinds where rk + 1 = 3",
    )


@pytest.mark.parametrize("where", ["area = 'n'", "rk = 2 and area = 'n'"])
def test_a_window_shown_over_other_rows_is_refused(where: str) -> None:
    """Shown, a rank is over the rows the WHERE kept: not the one stored."""
    with pytest.raises(NoDatasourceException):
        _reader("kind", "area", "rk").execute_text(f"where {where} select kind, rk;")


def test_a_value_read_from_another_stored_one() -> None:
    """`nested` is not stored, `tag` is: computed from the stored `tag`."""
    _check(
        _reader("kind", "tag", "through"),
        "select kind, nested, through;",
        "select kind, nested, through from kinds",
    )


@pytest.mark.parametrize("value", ROW_VALUES)
def test_an_empty_table_beside_its_scalar(value: str) -> None:
    executor = _reader("kind", value, "through", rows=f"{ROWS} LIMIT 0")
    rows = executor.execute_text(f"select kind, {value}, through;")[-1].fetchall()
    assert rows == []


def test_a_value_its_rows_can_compute_is_still_two() -> None:
    """With the rows in scope the WHERE tests the value over all of them and
    the select shows it over those it kept, stored or not."""
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_raw_sql(
        "CREATE TABLE raw AS SELECT * FROM (VALUES (1, 'a', 1), (2, 'a', 9), (3, 'b', NULL))"
        " t(id, kind, v)"
    )
    executor.execute_raw_sql(
        "CREATE TABLE kinds AS SELECT * FROM (VALUES ('a', 4), ('b', 0)) t(kind, twice)"
    )
    executor.parse_text(VALUES + """
root datasource raw (id, kind, v) grain (id) address raw;
root datasource kinds (kind, twice) grain (kind) address kinds;
""")
    rows = executor.execute_text("where twice = 4 and v > 5 select kind, twice;")
    assert [tuple(r) for r in rows[-1].fetchall()] == [("a", 2)]


BUILD_RAW = """CREATE TABLE raw AS SELECT * FROM (VALUES
    (1, 'b', 'n', 5), (2, 'b', 'n', 6), (3, 'a', 'n', NULL), (4, 'c', 's', NULL)
) t(id, kind, area, v)"""


def _build(tmp_path: Path, columns: str, where: str, order: str) -> list[tuple]:
    target = (tmp_path / "kinds.parquet").as_posix()
    executor = Dialects.DUCK_DB.default_executor(
        environment=Environment(working_path=tmp_path)
    )
    executor.execute_raw_sql(BUILD_RAW)
    executor.execute_raw_sql("CREATE TABLE stamp AS SELECT 7 AS through")
    executor.parse_text(f"""{VALUES}
root datasource raw (id, kind, area, v) grain (id) address raw;
root datasource stamp (through) address stamp;
datasource kinds ({columns})
grain (kind, area)
file `{target}`
where {where}
{order};
""")
    executor.update_datasource(executor.environment.datasources["kinds"])
    return duckdb.sql(f"""SELECT * EXCLUDE (file_row_number) FROM
        read_parquet('{target}', file_row_number = true)
        ORDER BY file_row_number""").fetchall()


SORTED = "order by kind asc, area asc"


def test_a_sorted_build_reads_back_what_it_computed(tmp_path: Path) -> None:
    """A `case` over counts at three grains beside a watermark (tree_reporting's
    foliage_defaults): the target stores the answer and none of the counts."""
    assert _build(
        tmp_path, "kind, area, level, tag, through", "kind is not null", SORTED
    ) == [
        ("a", "n", "area", "none", 7),
        ("b", "n", "kind", "some", 7),
        ("c", "s", "all", "none", 7),
    ]


@pytest.mark.parametrize("order", ["", SORTED], ids=["unsorted", "sorted"])
@pytest.mark.parametrize(
    "columns", ["kind, area, tag, through", "kind, area, total", "kind, area, size"]
)
def test_a_build_of_no_rows_writes_none(
    tmp_path: Path, columns: str, order: str
) -> None:
    assert _build(tmp_path, columns, "kind = 'z'", order) == []
