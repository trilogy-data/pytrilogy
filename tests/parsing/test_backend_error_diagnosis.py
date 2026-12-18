import pytest

from trilogy.core.exceptions import InvalidSyntaxException
from trilogy.parsing.v2.lark_backend import parse_lark
from trilogy.parsing.v2.pest_backend import parse_pest


def test_lark_leading_from_is_101() -> None:
    with pytest.raises(InvalidSyntaxException, match=r"Syntax \[101\]"):
        parse_lark("FROM 1;")


def test_pest_from_prefixed_identifier_is_not_101() -> None:
    with pytest.raises(InvalidSyntaxException) as exc:
        parse_pest("select 1 as a fromage;")
    assert "Syntax [101]" not in str(exc.value)
