import pytest

from trilogy import Dialects
from trilogy.core.exceptions import InvalidSyntaxException

MODEL = """
const st <- struct(1 -> a);
const nested <- struct(struct(5 -> a) -> q);
const items <- [struct(1 -> a)];
const mp <- {'a': 1};
def field(m) -> m['a'];
def plus_one(m) -> m['a'] + 1;
def deep(m) -> m['q']['a'];
def element(m) -> m[1]['a'];
key id int;
property id.c struct<a: int, d: struct<e: int>>;
datasource t (id, c) grain (id)
query '''select 1 id, {'a': 4, 'd': {'e': 6}} c''';
"""


@pytest.mark.parametrize(
    "expression,expected",
    [
        ("st['a']", 1),
        ("st['a'] + 1", 2),
        ("(st)['a']", 1),
        ("struct(1 -> a)['a']", 1),
        ("nested['q']['a']", 5),
        ("items[1]['a']", 1),
        ("mp['a']", 1),
        ("c['a'] + 1", 5),
        ("c['d']['e']", 6),
        ("sum(c['a'])", 4),
        ("@field(st)", 1),
        ("@field(mp)", 1),
        ("@field(c)", 4),
        ("@plus_one(st)", 2),
        ("@plus_one(mp)", 2),
        ("@deep(nested)", 5),
        ("@element(items)", 1),
    ],
)
def test_key_access(expression: str, expected: int):
    rows = Dialects.DUCK_DB.default_executor().execute_text(
        MODEL + f"select {expression} as x;"
    )[-1]
    assert [tuple(r) for r in rows.fetchall()] == [(expected,)]


def test_key_access_of_a_missing_field():
    with pytest.raises(InvalidSyntaxException, match="struct has no field zz"):
        Dialects.DUCK_DB.default_executor().parse_text(MODEL + "select st['zz'] as x;")
