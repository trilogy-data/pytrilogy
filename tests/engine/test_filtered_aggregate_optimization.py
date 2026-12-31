import re

import pytest

from trilogy import Dialects

MODEL = """
key id int;
property id.g string;
property id.v int;
datasource values (id, g, v)
grain (id)
query '''
select 1 id, 'a' g, 10 v
union all select 2, 'a', 1
union all select 3, 'b', 1
''';

auto filtered <- sum(v ? v > 5) by g;
"""


def test_filtered_aggregate_moves_to_input_when_consumer_rejects_null() -> None:
    engine = Dialects.DUCK_DB.default_executor()
    query = engine.generate_sql(MODEL + "where filtered > 0 select g, filtered;")[-1]

    assert "sum(CASE" not in query
    assert engine.execute_text(MODEL + "where filtered > 0 select g, filtered;")[
        -1
    ].fetchall() == [("a", 10)]


def test_filtered_aggregate_preserves_empty_groups_without_rejection() -> None:
    engine = Dialects.DUCK_DB.default_executor()
    text = MODEL + "select g, filtered order by g asc;"
    query = engine.generate_sql(text)[-1]

    assert "sum(CASE" in query
    assert engine.execute_text(text)[-1].fetchall() == [("a", 10), ("b", None)]


def test_filtered_aggregate_does_not_narrow_unfiltered_aggregate() -> None:
    engine = Dialects.DUCK_DB.default_executor()
    text = MODEL + "auto total <- sum(v) by g; where filtered > 0 select g, total;"

    assert engine.execute_text(text)[-1].fetchall() == [("a", 11)]


def test_filtered_aggregate_moves_when_global_rollup_ignores_nulls() -> None:
    engine = Dialects.DUCK_DB.default_executor()
    text = MODEL + "auto highest <- max(filtered) by *; select highest;"
    query = engine.generate_sql(text)[-1]

    assert "sum(CASE" not in query
    assert engine.execute_text(text)[-1].fetchall() == [(10,)]


NAMED = "auto big <- v + 0 ? v > 5; auto cased <- case when v > 5 then v else null end;"


@pytest.mark.parametrize(
    "select,expected",
    [
        ("sum(v * v ? v > 5) as total", 100),
        ("sum(big) as total", 10),
        ("sum(big * big) as total", 100),
        ("sum(cased) as total", 10),
    ],
)
def test_shared_filter_moves_from_inside_an_expression(
    select: str, expected: int
) -> None:
    engine = Dialects.DUCK_DB.default_executor()
    text = MODEL + NAMED + f"select g, {select} having total > 0;"
    query = engine.generate_sql(text)[-1]

    assert re.search(r'WHERE\s+"\w+"\."v" > 5', query), query
    assert engine.execute_text(text)[-1].fetchall() == [("a", expected)]


@pytest.mark.parametrize(
    "select,expected",
    [
        (
            "sum(coalesce(v ? v > 5, 0)) as total, count(id ? v > 5) as n",
            [("a", 10, 1)],
        ),
        ("sum(v ? v > 5) as total, sum(v ? v < 5) as n", [("a", 10, 1)]),
        ("sum(v ? v > 5) as total, count(id) as n", [("a", 10, 2)]),
        (
            "sum(case when v > 5 then v else 1 end) as total, count(id ? v > 5) as n",
            [("a", 11, 1)],
        ),
    ],
)
def test_filter_stays_when_another_aggregate_reads_the_row(
    select: str, expected: list[tuple]
) -> None:
    engine = Dialects.DUCK_DB.default_executor()
    text = MODEL + f"select g, {select} having total > 5;"

    assert engine.execute_text(text)[-1].fetchall() == expected


def test_grainless_filtered_aggregate_keeps_its_row_when_nothing_passes() -> None:
    engine = Dialects.DUCK_DB.default_executor()
    text = MODEL + "select sum(v ? v > 99) as total, count(id ? v > 99) as n;"

    assert engine.execute_text(text)[-1].fetchall() == [(None, 0)]
