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
}
ROWS = """VALUES
    ('a', 'n', 'some', 2, 4, 0.5, 'SOME', 'kind', 2, 'big', 7, 4),
    ('b', 'n', 'none', 0, 0, 0.0, 'NONE', 'area', 0, 'big', 7, 4),
    ('c', 's', 'none', 0, 0, 0.0, 'NONE', 'all', 0, 'big', 7, 4)"""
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


@pytest.mark.parametrize("shown", ["kind", "kind, {value}"])
@pytest.mark.parametrize(
    "value, where",
    [("size", "size = 'big'"), ("size", "size = 'small'"), ("rk", "rk = 2")],
)
def test_where_on_a_stored_scalar_or_rank(value: str, where: str, shown: str) -> None:
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_raw_sql(
        "CREATE TABLE kinds AS SELECT * FROM (VALUES ('a', 'big', 1), ('b', 'big', 2))"
        " t(kind, size, rk)"
    )
    executor.parse_text(VALUES + """
auto rk <- rank(kind) over (order by measured desc);
root datasource kinds (kind, size, rk) grain (kind) address kinds;
""")
    shown = shown.format(value=value)
    expected = executor.execute_raw_sql(
        f"select {shown} from kinds where {where}"
    ).fetchall()
    rows = executor.execute_text(f"where {where} select {shown};")[-1].fetchall()
    assert sorted(map(tuple, rows)) == sorted(map(tuple, expected))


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
