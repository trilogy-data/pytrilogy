"""A dimension keyed on a surrogate, its code bound `~` by the fact (#1408):
the members no fact names are extension rows whatever is selected beside them."""

import pytest

from tests.helpers.rows import fetch_rows
from trilogy import Dialects

MODEL = """
key airport_id int;
{code} airport_id.code string;
property airport_id.aname string;
key model int;
property model.mname string;
key carrier string;
property carrier.cname string;
key id int;
datasource airports (airport_id, code, aname: ?aname) grain (airport_id)
query '''select * from (values (1, 'X', 'Xray'), (2, 'Y', 'Yankee'){extra})
    t(airport_id, code, aname)''';
datasource models (model, mname) grain (model)
query '''select * from (values (1, 'm1'), (2, 'm2')) t(model, mname)''';
datasource carriers (carrier, cname) grain (carrier)
query '''select * from (values ('P', 'Pan'), ('Q', 'Quick')) t(carrier, cname)''';
datasource flights (id, code: ~code, model: ~model, carrier: ~carrier) grain (id)
query '''select * from (values (1, 'X', 1, 'P'), (2, 'X', 1, 'P'))
    t(id, code, model, carrier)''';
"""

SELECTS = [
    ("aname, count(id) as n", [("Xray", 2), ("Yankee", 0)]),
    (
        "aname, mname, count(id) as n",
        [("Xray", "m1", 2), ("Yankee", None, 0), (None, "m2", 0)],
    ),
    (
        "aname, cname, count(id) as n",
        [("Xray", "Pan", 2), ("Yankee", None, 0), (None, "Quick", 0)],
    ),
    (
        "aname, mname, cname, count(id) as n",
        [
            ("Xray", "m1", "Pan", 2),
            ("Yankee", None, None, 0),
            (None, "m2", None, 0),
            (None, None, "Quick", 0),
        ],
    ),
    ("aname, mname", [("Xray", "m1"), ("Yankee", None), (None, "m2")]),
]


def _rows(query: str, code: str = "property", extra: str = "") -> list[tuple]:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(code=code, extra=extra))
    return sorted((tuple(r) for r in fetch_rows(executor, query)), key=str)


@pytest.mark.parametrize("code", ["property", "unique property"])
@pytest.mark.parametrize("select,expected", SELECTS)
def test_an_unmatched_member_is_kept(
    code: str, select: str, expected: list[tuple]
) -> None:
    assert _rows(f"select {select};", code) == sorted(expected, key=str)


def test_members_sharing_a_code_or_lacking_one_are_kept() -> None:
    assert _rows(
        "select aname, mname, count(id) as n;",
        extra=", (3, 'Y', 'Yank2'), (4, NULL, 'NoCode')",
    ) == [
        ("NoCode", None, 0),
        ("Xray", "m1", 2),
        ("Yank2", None, 0),
        ("Yankee", None, 0),
        (None, "m2", 0),
    ]


def test_a_where_on_the_fact_drops_the_unmatched_member() -> None:
    assert _rows("where id is not null select aname, mname, count(id) as n;") == [
        ("Xray", "m1", 2)
    ]


def _joins(query: str, code: str) -> int:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(MODEL.format(code=code, extra=""))
    return executor.generate_sql(query)[-1].count("JOIN")


@pytest.mark.parametrize(
    "where", ["aname = 'Yankee'", "airport_id = 2", "code = 'Y'", "aname != 'Xray'"]
)
@pytest.mark.parametrize("code", ["property", "unique property"])
@pytest.mark.parametrize(
    "select,expected,joins",
    [
        ("aname, count(id) as n", [("Yankee", 0)], 1),
        ("aname, mname, count(id) as n", [("Yankee", None, 0)], 2),
        ("aname, mname", [("Yankee", None)], 2),
    ],
)
def test_a_where_on_the_dimension_reads_it_once(
    where: str, code: str, select: str, expected: list[tuple], joins: int
) -> None:
    query = f"where {where} select {select};"
    assert _rows(query, code) == expected
    assert _joins(query, code) == joins


@pytest.mark.parametrize("code", ["property", "unique property"])
@pytest.mark.parametrize(
    "where,expected",
    [
        ("aname is null", [(None, 0)]),
        ("aname is not null and model is null", [("Yankee", 0)]),
        ("coalesce(aname, 'q') != 'Xray'", [("Yankee", 0), (None, 0)]),
    ],
)
def test_a_where_holding_on_null_reads_the_dimension_once(
    where: str, code: str, expected: list[tuple]
) -> None:
    query = f"where {where} select aname, count(id) as n;"
    assert _rows(query, code, extra=", (3, 'Z', NULL)") == expected
    assert _joins(query, code) == 1


def test_the_filter_reaches_a_member_no_output_names() -> None:
    query = (
        "where aname = 'Yankee' "
        "select code, count(id) as n, coalesce(aname, 'none') as z;"
    )
    assert _rows(query) == [("Y", 0, "Yankee")]


def test_a_window_ranks_the_groups_the_where_kept() -> None:
    query = (
        "where aname is not null and mname is null "
        "select aname, count(id) as n, rank aname order by aname as rk;"
    )
    assert _rows(query, extra=", (3, 'Z', 'Alpha')") == [
        ("Alpha", 0, 1),
        ("Yankee", 0, 2),
    ]


@pytest.mark.parametrize(
    "select,expected,joins",
    [
        ("code, count(id) by * as t", [("Y", 0)], 1),
        ("code, count(id) as n, rank aname order by aname as rk", [("Y", 0, 1)], 2),
    ],
)
def test_a_where_the_facts_apply_alone_joins_them_to_no_dimension(
    select: str, expected: list[tuple], joins: int
) -> None:
    query = f"where code = 'Y' select {select};"
    assert _rows(query) == expected
    assert _joins(query, "unique property") == joins


def test_a_value_pinned_to_the_dimension_key_reads_it_once() -> None:
    query = "where code = 'Y' select code, coalesce(id, 0) as z;"
    assert _rows(query) == [("Y", 0)]
    assert _joins(query, "property") == 1
