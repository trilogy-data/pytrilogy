from dataclasses import replace

import pytest

from trilogy.core.enums import JoinType
from trilogy.core.models.execute.joins import Join
from trilogy.core.processing.join_facts import (
    JoinFacts,
    JoinOrderOutput,
    SideFacts,
)
from trilogy.core.processing.join_order import resolve_join_order_v2
from trilogy.core.processing.join_preservation import ensure_content_preservation
from trilogy.core.processing.join_rows import restore_unpadded_joins
from trilogy.core.processing.join_sides import _stated_order

Columns = dict[str, set[str]]


def _shared(columns: Columns) -> dict[frozenset[str], frozenset[str]]:
    sides = sorted(columns)
    return {
        frozenset({a, b}): frozenset(columns[a] & columns[b])
        for i, a in enumerate(sides)
        for b in sides[i + 1 :]
    }


def _sides(
    columns: Columns, partials: dict[str, list[str]] | None = None
) -> dict[str, SideFacts]:
    return {
        node: SideFacts(
            columns=frozenset(held),
            partials=frozenset((partials or {}).get(node, ())),
        )
        for node, held in columns.items()
    }


def _facts(columns: Columns, partials: dict[str, list[str]]) -> JoinFacts:
    return JoinFacts(
        sides=_sides(columns, partials),
        pair_keys=_shared(columns),
        demanded_domains=frozenset().union(*columns.values()),
    )


def _resolve(facts: JoinFacts) -> list[JoinOrderOutput]:
    """The walk over the order resolve states for `facts`, its `side_ranks`
    read as the plan's."""
    ranks = _stated_order(facts.side_ranks, facts, frozenset())
    return resolve_join_order_v2(replace(facts, side_ranks=ranks))


def test__resolve():
    columns = {
        "ds~orders": {"c~order_id", "c~product_id", "c~customer_id"},
        "ds~products": {"c~product_id", "c~price"},
        "ds~customer": {"c~customer_id", "c~customer_name"},
        "ds~customer_address": {"c~customer_id", "c~address", "c~city"},
    }

    partials = {
        "ds~orders": ["c~customer_id", "c~product_id"],
        "ds~customer_address": ["c~customer_id"],
    }

    output = _resolve(_facts(columns, partials))

    # every join here binds a partial (subset-declared) key, so all render
    # preserving — the optimizer narrows later when the superset side proves
    # complete (docs/subset_union_join_design.md). A FULL keys on EVERY left
    # provider (coalesced in the ON): after the earlier preserving joins a
    # row can carry the key on either side alone, and a single-provider ON
    # would fail to pair it and split its group across output rows.
    assert output == [
        JoinOrderOutput(
            right="ds~orders",
            type=JoinType.FULL,
            keys={"ds~products": {"c~product_id"}},
        ),
        JoinOrderOutput(
            right="ds~customer",
            type=JoinType.FULL,
            keys={"ds~orders": {"c~customer_id"}},
        ),
        JoinOrderOutput(
            right="ds~customer_address",
            type=JoinType.FULL,
            keys={
                "ds~customer": {"c~customer_id"},
                "ds~orders": {"c~customer_id"},
            },
        ),
    ]


def _shared_key() -> Columns:
    return {ds: {"c~k"} for ds in ("ds~a", "ds~b", "ds~c")}


def test_sides_pair_only_on_their_own_planned_keys():
    columns = _shared_key()
    columns["ds~a"].add("c~x")
    columns["ds~b"].add("c~x")
    planned = _resolve(
        JoinFacts(
            sides=_sides(columns),
            pair_keys={
                frozenset({"ds~a", "ds~b"}): frozenset({"c~x"}),
                frozenset({"ds~b", "ds~c"}): frozenset({"c~k"}),
                frozenset({"ds~a", "ds~c"}): frozenset(),
            },
        ),
    )
    assert [(j.right, j.keys) for j in planned] == [
        ("ds~b", {"ds~a": {"c~x"}}),
        ("ds~c", {"ds~b": {"c~k"}}),
    ]


def test_a_side_waits_for_its_planned_partner():
    planned = _resolve(
        JoinFacts(
            sides=_sides(_shared_key()),
            pair_keys={
                frozenset({"ds~a", "ds~b"}): frozenset({"c~k"}),
                frozenset({"ds~a", "ds~c"}): frozenset({"c~k"}),
                frozenset({"ds~b", "ds~c"}): frozenset(),
            },
        ),
    )
    assert [(j.right, j.keys) for j in planned] == [
        ("ds~b", {"ds~a": {"c~k"}}),
        ("ds~c", {"ds~a": {"c~k"}}),
    ]


def test_a_better_pairing_a_join_exposes_is_walked_next():
    columns = {
        "ds~a": {"c~p1"},
        "ds~b": {"c~p1", "c~p2"},
        "ds~c": {"c~p2"},
        "ds~d": {"c~p2", "c~q"},
        "ds~e": {"c~q"},
    }
    planned = _resolve(
        JoinFacts(
            sides=_sides(columns),
            authored_join_keys=frozenset({"c~p1"}),
            pair_keys={
                frozenset({"ds~a", "ds~b"}): frozenset({"c~p1"}),
                frozenset({"ds~b", "ds~c"}): frozenset({"c~p2"}),
                frozenset({"ds~b", "ds~d"}): frozenset({"c~p2"}),
                frozenset({"ds~d", "ds~e"}): frozenset({"c~q"}),
            },
        ),
    )
    assert [(j.right, j.keys) for j in planned] == [
        ("ds~b", {"ds~a": {"c~p1"}}),
        ("ds~d", {"ds~b": {"c~p2"}}),
        ("ds~e", {"ds~d": {"c~q"}}),
        ("ds~c", {"ds~b": {"c~p2"}}),
    ]


def test_of_two_lefts_on_the_same_keys_the_one_walked_first_is_kept():
    planned = _resolve(
        JoinFacts(
            sides={
                "ds~a": SideFacts(columns=frozenset({"c~k", "c~p"})),
                "ds~b": SideFacts(columns=frozenset({"c~k"})),
                "ds~c": SideFacts(
                    columns=frozenset({"c~k", "c~p"}), nullables=frozenset({"c~k"})
                ),
            },
            authored_join_keys=frozenset({"c~p"}),
            pair_keys={
                frozenset({"ds~a", "ds~c"}): frozenset({"c~k", "c~p"}),
                frozenset({"ds~a", "ds~b"}): frozenset({"c~k"}),
                frozenset({"ds~b", "ds~c"}): frozenset({"c~k"}),
            },
            side_ranks={"ds~a": 0, "ds~b": 1, "ds~c": 2},
        )
    )
    assert [(j.right, j.redundant) for j in planned] == [
        ("ds~c", {}),
        ("ds~b", {"ds~c": {"c~k"}}),
    ]


def test_a_side_preserved_past_an_inner_join_seeds_the_walk():
    k = "c~k"
    planned = _resolve(
        JoinFacts(
            sides={
                "ds~a": SideFacts(
                    columns=frozenset({k, "c~x"}), held_spans=frozenset({k})
                ),
                "ds~b": SideFacts(columns=frozenset({k, "c~y"})),
                "ds~c": SideFacts(columns=frozenset({k, "c~z"})),
            },
            region_partition=(frozenset({k}),),
            pair_keys={
                frozenset(pair): frozenset({k})
                for pair in (("ds~a", "ds~b"), ("ds~a", "ds~c"), ("ds~b", "ds~c"))
            },
        )
    )
    assert [(j.right, j.type, set(j.keys)) for j in planned] == [
        ("ds~b", JoinType.LEFT_OUTER, {"ds~a"}),
        ("ds~c", JoinType.LEFT_OUTER, {"ds~a"}),
    ]


def test_a_solid_value_null_pairing_walks_before_a_held_span():
    planned = _resolve(
        JoinFacts(
            sides={
                "ds~r": SideFacts(
                    columns=frozenset({"c~s", "c~v"}), held_spans=frozenset({"c~s"})
                ),
                "ds~a": SideFacts(
                    columns=frozenset({"c~s", "c~v"}),
                    nullables=frozenset({"c~v"}),
                    value_nullables=frozenset({"c~v"}),
                ),
                "ds~b": SideFacts(columns=frozenset({"c~v"})),
            },
            pair_keys={
                frozenset({"ds~r", "ds~a"}): frozenset({"c~s"}),
                frozenset({"ds~a", "ds~b"}): frozenset({"c~v"}),
                frozenset({"ds~r", "ds~b"}): frozenset({"c~v"}),
            },
        )
    )
    assert [(j.right, j.keys) for j in planned] == [
        ("ds~b", {"ds~a": {"c~v"}}),
        ("ds~r", {"ds~a": {"c~s"}, "ds~b": {"c~v"}}),
    ]


def test_a_second_island_seeds_on_nothing_then_walks_its_pairings():
    columns = {
        "ds~a": {"c~j"},
        "ds~b": {"c~j"},
        "ds~c": {"c~k"},
        "ds~d": {"c~k"},
    }
    planned = _resolve(JoinFacts(sides=_sides(columns), pair_keys=_shared(columns)))
    assert [(j.right, j.type, j.keys) for j in planned] == [
        ("ds~b", JoinType.INNER, {"ds~a": {"c~j"}}),
        ("ds~c", JoinType.INNER, {}),
        ("ds~d", JoinType.INNER, {"ds~c": {"c~k"}}),
    ]


def test_sides_sharing_a_column_the_plan_does_not_name_join_on_nothing():
    joins = _resolve(JoinFacts(sides=_sides(_shared_key())))
    assert [(j.right, j.keys) for j in joins] == [("ds~b", {}), ("ds~c", {})]


def test_a_side_the_plan_pairs_on_nothing_joins_on_nothing():
    planned = _resolve(
        JoinFacts(
            sides=_sides(_shared_key()),
            pair_keys={frozenset({"ds~a", "ds~b"}): frozenset({"c~k"})},
        )
    )
    assert [(j.right, j.keys) for j in planned] == [
        ("ds~b", {"ds~a": {"c~k"}}),
        ("ds~c", {}),
    ]


def test_a_side_sharing_no_column_joins_on_nothing_after_the_pivots():
    columns = {**_shared_key(), "ds~d": {"c~x"}}
    joins = _resolve(JoinFacts(sides=_sides(columns), pair_keys=_shared(columns)))
    assert [(j.left, j.right, j.keys) for j in joins][-1] == ("ds~a", "ds~d", {})


def _step(right: str, jointype: JoinType, left: str) -> JoinOrderOutput:
    """`right` joined onto `left` on `id`."""
    return JoinOrderOutput(right=right, type=jointype, keys={left: {"id"}})


def test_empty_joins_list():
    """Test that an empty list doesn't cause any errors."""
    joins = []
    ensure_content_preservation(joins)
    assert joins == []


def test_single_join_unchanged():
    """Test that a single join remains unchanged regardless of type."""
    join = _step("table_b", JoinType.INNER, "table_a")
    joins = [join]
    ensure_content_preservation(joins)
    assert join.type == JoinType.INNER


def test_full_join_always_skipped():
    """Test that FULL joins are never modified."""
    join1 = _step("table_b", JoinType.LEFT_OUTER, "table_a")
    join2 = _step("table_c", JoinType.FULL, "table_b")
    joins = [join1, join2]
    ensure_content_preservation(joins)
    assert join2.type == JoinType.FULL


def test_no_prior_null_introducing_joins():
    """Test that join types remain unchanged when no prior joins introduce nulls."""
    join1 = _step("table_b", JoinType.INNER, "table_a")
    join2 = _step("table_c", JoinType.INNER, "table_b")
    joins = [join1, join2]
    ensure_content_preservation(joins)
    assert join1.type == JoinType.INNER
    assert join2.type == JoinType.INNER


def test_prior_left_outer_promotes_to_left_outer():
    """Test that a prior LEFT_OUTER join promotes current join to LEFT_OUTER."""
    join1 = _step("table_b", JoinType.LEFT_OUTER, "table_a")
    join2 = _step("table_c", JoinType.INNER, "table_b")
    joins = [join1, join2]
    ensure_content_preservation(joins)
    assert join1.type == JoinType.LEFT_OUTER
    assert join2.type == JoinType.LEFT_OUTER
    assert join1.own_type is None
    assert join2.own_type == JoinType.INNER


def test_prior_right_outer_promotes_to_left_outer():
    """A prior RIGHT_OUTER padded table_a into the accumulated stream; a join
    keyed off table_a preserves that stream (its left), not table_c."""
    join1 = _step("table_b", JoinType.RIGHT_OUTER, "table_a")
    join2 = JoinOrderOutput(
        right="table_c",
        type=JoinType.INNER,
        keys={"table_a": {"id"}},  # table_a is in join1.lefts
    )
    joins = [join1, join2]
    ensure_content_preservation(joins)
    assert join1.type == JoinType.RIGHT_OUTER
    assert join2.type == JoinType.LEFT_OUTER


def test_prior_right_outer_keyed_on_its_preserved_side_unchanged():
    join1 = _step("table_b", JoinType.RIGHT_OUTER, "table_a")
    join2 = _step("table_c", JoinType.INNER, "table_b")
    joins = [join1, join2]
    ensure_content_preservation(joins)
    assert join2.type == JoinType.INNER


def test_prior_full_join_promotes_to_full():
    """A prior FULL join null-extends BOTH its sides and is symmetric
    (``A FULL B`` == ``B FULL A``), so a join building on either side is upgraded
    to FULL when it is keyed on the FULL's spine and that key is a demanded
    domain. Anything weaker would depend on which side the ordering recorded
    as the FULL's left/right, making the plan order-dependent."""
    join1 = _step("table_b", JoinType.FULL, "table_a")
    join2 = _step("table_c", JoinType.INNER, "table_b")
    joins = [join1, join2]
    ensure_content_preservation(joins, demanded_domains=frozenset({"id"}))
    assert join1.type == JoinType.FULL
    assert join2.type == JoinType.FULL


def test_prior_full_join_undemanded_spine_preserves_the_stream_only():
    """Two facts partial on a key pivot through its complete dimension: with
    the key undemanded, the dimension's unmatched rows are nobody's."""
    join1 = _step("table_b", JoinType.FULL, "table_a")
    join2 = _step("table_c", JoinType.INNER, "table_b")
    ensure_content_preservation([join1, join2])
    assert join2.type == JoinType.LEFT_OUTER


def test_prior_full_join_order_invariant():
    """Building on either side of a symmetric FULL must give the same result."""
    for left, right in (("table_a", "table_b"), ("table_b", "table_a")):
        j1 = _step(right, JoinType.FULL, left)
        # join builds on table_b regardless of which side it was in the FULL
        j2 = _step("table_c", JoinType.INNER, "table_b")
        joins = [j1, j2]
        ensure_content_preservation(joins, demanded_domains=frozenset({"id"}))
        assert j2.type == JoinType.FULL, (left, right)


def test_both_prior_paddings_preserve_the_stream():
    """A LEFT padded table_b and a RIGHT padded table_d, both into the
    accumulated stream; a join keyed off both preserves that stream."""
    join1 = _step("table_b", JoinType.LEFT_OUTER, "table_a")
    join2 = _step("table_c", JoinType.RIGHT_OUTER, "table_d")
    join3 = JoinOrderOutput(
        right="table_e",
        type=JoinType.INNER,
        keys={"table_b": {"id"}, "table_d": {"id"}},
    )
    joins = [join1, join2, join3]
    ensure_content_preservation(joins)
    assert join1.type == JoinType.LEFT_OUTER
    assert join2.type == JoinType.RIGHT_OUTER
    assert join3.type == JoinType.LEFT_OUTER


def test_complex_chain_with_multiple_promotions():
    """Test a complex chain of joins with multiple type promotions."""
    join1 = _step("table_b", JoinType.LEFT_OUTER, "table_a")
    join2 = _step("table_c", JoinType.INNER, "table_b")
    join3 = _step("table_d", JoinType.INNER, "table_c")
    joins = [join1, join2, join3]
    ensure_content_preservation(joins)
    assert join1.type == JoinType.LEFT_OUTER
    assert join2.type == JoinType.LEFT_OUTER  # promoted due to join1
    assert join3.type == JoinType.LEFT_OUTER  # promoted due to join2


def test_no_overlap_in_keys_no_promotion():
    """Test that joins with no overlapping keys don't affect each other."""
    join1 = _step("table_b", JoinType.LEFT_OUTER, "table_a")
    join2 = JoinOrderOutput(
        right="table_d",
        type=JoinType.INNER,
        keys={"table_c": {"id"}},  # No overlap with join1
    )
    joins = [join1, join2]
    ensure_content_preservation(joins)
    assert join1.type == JoinType.LEFT_OUTER
    assert join2.type == JoinType.INNER  # Should remain unchanged


def test_multiple_keys_in_join():
    """Test joins with multiple keys in the keys dictionary."""
    join1 = JoinOrderOutput(
        right="table_b", type=JoinType.LEFT_OUTER, keys={"table_a": {"id", "name"}}
    )
    join2 = JoinOrderOutput(
        right="table_c",
        type=JoinType.INNER,
        keys={"table_b": {"id"}, "table_d": {"other_id"}},
    )
    joins = [join1, join2]
    ensure_content_preservation(joins)
    assert join1.type == JoinType.LEFT_OUTER
    assert join2.type == JoinType.LEFT_OUTER


def test_right_outer_with_multiple_predecessors():
    """Test RIGHT_OUTER logic with multiple predecessor joins."""
    join1 = _step("table_b", JoinType.INNER, "table_a")
    join2 = _step("table_c", JoinType.RIGHT_OUTER, "table_b")
    join3 = JoinOrderOutput(
        right="table_d",
        type=JoinType.INNER,
        keys={"table_a": {"id"}},  # table_a is in join2.lefts (via join1)
    )
    joins = [join1, join2, join3]
    ensure_content_preservation(joins)
    assert join1.type == JoinType.INNER
    assert join2.type == JoinType.RIGHT_OUTER
    assert join3.type == JoinType.INNER


def test_left_outer_already_correct_type():
    """Test that a join that already has the correct type is not modified."""
    join1 = _step("table_b", JoinType.LEFT_OUTER, "table_a")
    join2 = JoinOrderOutput(
        right="table_c",
        type=JoinType.LEFT_OUTER,  # Already the correct type
        keys={"table_b": {"id"}},
    )
    joins = [join1, join2]

    # Store original references to ensure they're the same objects
    original_join2 = join2

    ensure_content_preservation(joins)
    assert join1.type == JoinType.LEFT_OUTER
    assert join2.type == JoinType.LEFT_OUTER
    assert join2 is original_join2  # Same object reference


def test_edge_case_empty_keys():
    """Test behavior with empty keys dictionary."""
    join1 = JoinOrderOutput(
        right="table_b", type=JoinType.LEFT_OUTER, keys={}  # Empty keys
    )
    join2 = JoinOrderOutput(right="table_c", type=JoinType.INNER, keys={})  # Empty keys
    joins = [join1, join2]
    ensure_content_preservation(joins)
    assert join1.type == JoinType.LEFT_OUTER
    assert join2.type == JoinType.INNER  # No overlap, so no change


def test_modification_continues_processing():
    """Test that the continue statement works correctly after modification."""
    join1 = _step("table_b", JoinType.LEFT_OUTER, "table_a")
    join2 = _step("table_c", JoinType.INNER, "table_b")
    join3 = _step("table_d", JoinType.INNER, "table_c")
    joins = [join1, join2, join3]
    ensure_content_preservation(joins)

    # All should be promoted to LEFT_OUTER due to cascade effect
    assert join1.type == JoinType.LEFT_OUTER
    assert join2.type == JoinType.LEFT_OUTER
    assert join3.type == JoinType.LEFT_OUTER


def test_resolve_join_order_v2_multi_partial():
    """When two datasources share a concept as partial,
    they should both be kept as left join sources for
    a dimension table (enabling COALESCE)."""
    columns = {
        "ds~fact1": {"c~shared_id", "c~fact1_val"},
        "ds~fact2": {"c~shared_id", "c~fact2_val"},
        "ds~dim": {"c~shared_id", "c~dim_name"},
    }

    partials = {
        "ds~fact1": ["c~shared_id"],
        "ds~fact2": ["c~shared_id"],
    }

    # walked facts first: the dim joins last, onto both
    facts = JoinFacts(
        sides=_sides(columns, partials),
        pair_keys=_shared(columns),
        side_ranks={"ds~fact1": 0, "ds~fact2": 1, "ds~dim": 2},
    )
    output = resolve_join_order_v2(facts)

    assert len(output) == 2
    assert output[-1].right == "ds~dim"
    assert len(output[-1].keys) == 2


class _Node:
    def __init__(self, identifier: str):
        self.identifier = identifier


def _chain(first: JoinType, second: JoinType, own: JoinType | None) -> list[Join]:
    a, b, c = _Node("a"), _Node("b"), _Node("c")
    return [
        Join(left=a, right=b, join_type=first),  # type: ignore[arg-type]
        Join(left=b, right=c, join_type=second, own_type=own),  # type: ignore[arg-type]
    ]


def test_a_widened_join_narrows_back_once_its_padding_is_gone():
    joins = _chain(JoinType.INNER, JoinType.LEFT_OUTER, JoinType.INNER)
    restore_unpadded_joins(joins)  # type: ignore[arg-type]
    assert joins[1].join_type == JoinType.INNER


def test_a_widened_join_stays_wide_while_its_left_is_padded():
    joins = _chain(JoinType.LEFT_OUTER, JoinType.LEFT_OUTER, JoinType.INNER)
    restore_unpadded_joins(joins)  # type: ignore[arg-type]
    assert joins[1].join_type == JoinType.LEFT_OUTER


def test_an_own_type_never_widens_a_join():
    joins = _chain(JoinType.INNER, JoinType.INNER, JoinType.LEFT_OUTER)
    restore_unpadded_joins(joins)  # type: ignore[arg-type]
    assert joins[1].join_type == JoinType.INNER


@pytest.mark.parametrize(
    "narrowed, own, restored",
    [
        (JoinType.LEFT_OUTER, JoinType.RIGHT_OUTER, JoinType.INNER),
        (JoinType.RIGHT_OUTER, JoinType.LEFT_OUTER, JoinType.INNER),
        (JoinType.FULL, JoinType.RIGHT_OUTER, JoinType.RIGHT_OUTER),
        (JoinType.LEFT_OUTER, JoinType.FULL, JoinType.LEFT_OUTER),
    ],
)
def test_a_restored_join_keeps_a_side_only_both_its_types_keep(
    narrowed: JoinType, own: JoinType, restored: JoinType
):
    joins = _chain(JoinType.INNER, narrowed, own)
    restore_unpadded_joins(joins)  # type: ignore[arg-type]
    assert joins[1].join_type == restored
