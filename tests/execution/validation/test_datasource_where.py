"""Validation reads the rows a datasource's `where` serves, as a query does."""

import pytest

from trilogy import Dialects, Executor
from trilogy.core.exceptions import ModelValidationError

MODEL = """
key id int;
property id.size float;
property id.kind string;
property id.code int[0..10];
unique property id.name string;

datasource objects (id: id, size: size, kind: kind, code: code, name: name)
grain (id)
query '''select 1 as id, 2.0 as size, 'a' as kind, 1 as code, 'x' as name
union all select {bad_row} '''
{where};
"""

BAD_ROWS = {
    "null": "2, null, 'b', 1, 'y'",
    "grain": "1, 3.0, 'b', 1, 'y'",
    "domain": "2, 1.0, 'b', 99, 'y'",
    "unique": "2, 1.0, 'b', 1, 'x'",
}

KEY_SOURCES = """
key id int;
property id.kind string;

datasource everything (id: id) grain (id)
query '''select 1 as id''';

datasource objects (id: id, kind: kind) grain (id)
query '''select 1 as id, 'a' as kind union all select 2, 'b' '''
{where};
"""

NOT_NULL = """
key id int;
property id.size float;

datasource objects (id: id, size: size) grain (id)
query '''select 1 as id, 2.0 as size union all select 2, null'''
where size is not null;
"""


def _executor(model: str) -> Executor:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(model)
    return executor


@pytest.mark.parametrize("bad_row", BAD_ROWS.values(), ids=BAD_ROWS.keys())
def test_rows_the_where_excludes_are_not_validated(bad_row: str):
    executor = _executor(MODEL.format(bad_row=bad_row, where="where kind = 'a'"))
    executor.execute_text("validate datasources objects;")


@pytest.mark.parametrize("bad_row", BAD_ROWS.values(), ids=BAD_ROWS.keys())
@pytest.mark.parametrize("where", ["", "where kind in ('a', 'b')"])
def test_rows_served_are_still_validated(bad_row: str, where: str):
    executor = _executor(MODEL.format(bad_row=bad_row, where=where))
    with pytest.raises(ModelValidationError):
        executor.execute_text("validate datasources objects;")


def test_key_values_the_where_excludes_are_not_missing_elsewhere():
    _executor(KEY_SOURCES.format(where="where kind = 'a'")).execute_text(
        "validate all;"
    )
    with pytest.raises(ModelValidationError, match="are missing there"):
        _executor(KEY_SOURCES.format(where="")).execute_text("validate all;")


@pytest.mark.parametrize(
    "query,expected",
    [
        ("select id, size;", [(1, 2.0)]),
        ("select count(id) as c where size is not null;", [(1,)]),
    ],
)
def test_a_not_null_where_on_a_non_nullable_column_filters_as_validated(
    query: str, expected: list[tuple]
):
    """The column is non-null only because of the `where`, so a query keeps it."""
    executor = _executor(NOT_NULL)
    executor.execute_text("validate datasources objects;")
    assert [tuple(r) for r in executor.execute_text(query)[-1].fetchall()] == expected
