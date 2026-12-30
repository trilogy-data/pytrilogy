"""What the group graph groups an extension region's rows by."""

import pytest

from tests.helpers.star_oracle import star_executor
from trilogy.core.enums import Derivation
from trilogy.core.processing.join_facts import SideFacts, whole_groups
from trilogy.core.processing.v4_helper import group_graph_buckets
from trilogy.core.processing.v4_helper.models import GroupBucket


def _aggregates(monkeypatch: pytest.MonkeyPatch, select: str) -> list[GroupBucket]:
    planned: dict[str, GroupBucket] = {}
    group = group_graph_buckets.group_by_shown_values

    def capture(buckets, *args) -> None:
        group(buckets, *args)
        planned.update(buckets)

    monkeypatch.setattr(group_graph_buckets, "group_by_shown_values", capture)
    star_executor("property").generate_sql(select)
    return [b for b in planned.values() if b.derivation == Derivation.AGGREGATE]


@pytest.mark.parametrize(
    "select,grain,folded",
    [
        ("select id, mname, count(model) as n;", {"id", "mname"}, {"model"}),
        ("select id, mname, count(id) as n;", {"id"}, set()),
        ("select mname, max(w) as n;", {"mname"}, set()),
    ],
)
def test_an_aggregate_states_the_shown_values_it_would_lose(
    monkeypatch: pytest.MonkeyPatch, select: str, grain: set[str], folded: set[str]
) -> None:
    (bucket,) = _aggregates(monkeypatch, select)
    assert bucket.grain_components == {f"local.{g}" for g in grain}
    keys = frozenset().union(*bucket.folded_on.values())
    assert {k.removeprefix("local.") for k in keys} == folded


@pytest.mark.parametrize(
    "keys,whole",
    [({"tail"}, True), ({"tail", "model"}, True), ({"model"}, False)],
)
def test_groups_are_whole_on_their_grain_and_what_it_determines(
    keys: set[str], whole: bool
) -> None:
    side = SideFacts(grain=frozenset({"tail"}), determined=frozenset({"model"}))
    assert whole_groups(side, side, keys) is whole
    assert not whole_groups(side, SideFacts(grain=frozenset({"id"})), keys)
