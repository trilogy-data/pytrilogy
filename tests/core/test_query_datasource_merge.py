from types import SimpleNamespace

import pytest

from trilogy.core.models.execute.datasource import (
    _check_mergeable,
    _merged_source_maps,
)


class _Source:
    def __init__(self, safe_identifier: str):
        self.safe_identifier = safe_identifier


def _side(**overrides) -> SimpleNamespace:
    base = {"grain": "g", "group_required": False, "join_derived_concepts": []}
    return SimpleNamespace(**{**base, **overrides})


@pytest.mark.parametrize(
    "override, message",
    [
        ({"grain": "other"}, "identical grain"),
        ({"group_required": True}, "group required flag"),
        ({"join_derived_concepts": ["x"]}, "join derived concepts"),
    ],
)
def test_merge_refuses_mismatched_sides(override, message):
    with pytest.raises(SyntaxError, match=message):
        _check_mergeable(_side(), _side(**override))


def test_merge_keeps_existence_sources_only_the_right_has():
    left = SimpleNamespace(source_map={}, existence_source_map={})
    stale, merged = _Source("ds"), _Source("ds")
    right = SimpleNamespace(source_map={}, existence_source_map={"k": {stale}})
    sources, existence = _merged_source_maps(left, right, {"ds": merged})
    assert dict(sources) == {}
    assert existence["k"] == {merged}
