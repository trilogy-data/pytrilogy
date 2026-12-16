"""What a join walk preserves: the leads it equates and the content-preservation
check after the walk."""

from __future__ import annotations

from collections.abc import Mapping

from trilogy.core.enums import JoinType
from trilogy.core.processing.utility import (
    PADS_LEFT_JOIN_TYPES,
    PADS_RIGHT_JOIN_TYPES,
    unpadded_join_type,
)

from .join_facts import JoinOrderOutput


def ensure_content_preservation(
    joins: list[JoinOrderOutput],
    authored_axis_keys: frozenset[str] = frozenset(),
    demanded_domains: frozenset[str] = frozenset(),
    grains: Mapping[str, frozenset[str]] | None = None,
    read_through: frozenset[tuple[str, str, str]] = frozenset(),
) -> None:
    """`grains` is each side's grain: a right its join's keys identify is a
    lookup, whose unmatched rows are its domain's, not an axis's content. A
    right that read every row of the stream (`JoinFacts.read_through`) keeps
    its own rows only: the stream's others are the ones it rejected."""
    for idx, review_join in enumerate(joins):
        predecessors = joins[:idx]
        if review_join.type == JoinType.FULL or review_join.rejects_left:
            continue
        if review_join.type == JoinType.RIGHT_OUTER and all(
            keys and all((review_join.right, left, k) in read_through for k in keys)
            for left, keys in review_join.keys.items()
        ):
            continue
        has_prior_left = False
        has_prior_right = False
        review_keys: set[str] = set().union(*review_join.keys.values())
        right_grain = (grains or {}).get(review_join.right, frozenset())
        lookup_off_axis = bool(
            right_grain
            and right_grain <= review_keys
            and not review_keys & authored_axis_keys
        )
        # a stream every row of which has a partner keeps its padded rows
        # without being preserved
        matched = review_join.matched_left and _stream_matched(
            review_join, predecessors
        )
        for pred in predecessors:
            on_pred_right = pred.right in review_join.lefts
            on_pred_left = any(x in review_join.lefts for x in pred.lefts)
            # A prior FULL padded rows into the accumulated stream, so this
            # join preserves its LEFT stream. It preserves its RIGHT relation
            # too when the FULL is an AUTHORED axis (row intent for both
            # sides' content), or when this join is keyed ON the FULL's own
            # spine (coalesced across both families) and the spine is a domain
            # this merge demands. A join keyed OFF the spine hangs off one
            # family: only get_join_type can license preserving it. Nor is a
            # lookup off the axis the axis's content: a date no sale fell on
            # is no customer's row, however the customers were merged.
            if pred.type == JoinType.FULL and (on_pred_right or on_pred_left):
                has_prior_left = True
                pred_keys: set[str] = set().union(*pred.keys.values())
                if (
                    review_keys
                    and review_keys <= pred_keys
                    and review_keys <= demanded_domains
                ) or (pred_keys & authored_axis_keys and not lookup_off_axis):
                    has_prior_right = True
                continue
            # Either way the padded relation is in the ACCUMULATED stream,
            # the left of this join, so that is the side to preserve.
            # Preserving this join's own right relation after a prior RIGHT
            # handed it unmatched rows nothing licensed: the users dimension
            # padded into a solid fact stream (`orders RIGHT JOIN items`, then
            # users keyed off orders), and a CASE over its columns took its
            # ELSE on the padding.
            if (pred.type == JoinType.LEFT_OUTER and on_pred_right) or (
                pred.type == JoinType.RIGHT_OUTER and on_pred_left
            ):
                has_prior_left = True
        # a prior right preservation only comes with a prior left one
        if has_prior_left:
            widened = unpadded_join_type(
                JoinType.FULL,
                review_join.type not in PADS_LEFT_JOIN_TYPES and not has_prior_right,
                review_join.type not in PADS_RIGHT_JOIN_TYPES and matched,
            )
            if widened != review_join.type:
                review_join.own_type = review_join.type
                review_join.type = widened


def _equated_lead(join: JoinOrderOutput, joins: list[JoinOrderOutput]) -> str | None:
    """The left a join's whole ON reads as one: its only left, or one holding
    every key that an earlier join equated each other left with on the keys
    that left joins on (`_inner_equated`, `_joined_onto`). The ON's
    `coalesce(a.k, b.k)` is then `a.k` on every row, so the pair is that
    left's."""
    if len(join.keys) == 1:
        return next(iter(join.keys))
    every = set().union(*join.keys.values())
    for lead, keys in join.keys.items():
        if keys == every and all(
            _inner_equated(lead, other, other_keys, joins)
            or _joined_onto(lead, other, other_keys, joins)
            for other, other_keys in join.keys.items()
            if other != lead
        ):
            return lead
    return None


def _joined_onto(a: str, b: str, keys: set[str], joins: list[JoinOrderOutput]) -> bool:
    """A join of `a` and `b` alone on every one of `keys` after which a row
    holds `b` only beside the `a` row it matched (`b` LEFT joined onto `a`,
    or `a` RIGHT joined onto `b`), so `b.k` is NULL or `a.k`."""
    for join in joins:
        if join.right == b and join.type == JoinType.LEFT_OUTER:
            left = a
        elif join.right == a and join.type == JoinType.RIGHT_OUTER:
            left = b
        else:
            continue
        if join.keys.keys() == {left} and keys <= join.keys[left]:
            return True
    return False


def _stream_matched(join: JoinOrderOutput, joins: list[JoinOrderOutput]) -> bool:
    """No join before `join` padded a row the proof that its left stream is
    matched (`JoinOrderOutput.matched_left`) does not hold for: one without
    the left its ON reads (`_equated_lead`), or, of lefts that are the
    stream's only sides, one without any of them."""
    lead = _equated_lead(join, joins)
    if lead is None:
        return all({j.right, *j.lefts} <= join.keys.keys() for j in joins)
    stream = set(joins[0].lefts) if joins else set()
    for pred in joins:
        if lead in stream and pred.type in PADS_LEFT_JOIN_TYPES:
            return False
        if pred.right == lead and pred.type in PADS_RIGHT_JOIN_TYPES:
            return False
        stream.add(pred.right)
    return True


def _inner_equated(
    a: str, b: str, keys: set[str], joins: list[JoinOrderOutput]
) -> bool:
    """An INNER join between `a` and `b` paired every one of `keys`: on every
    row since, the two hold the same value of each (both padded alike after)."""
    return any(
        join.type == JoinType.INNER
        and (
            join.right == b
            and keys <= join.keys.get(a, set())
            or join.right == a
            and keys <= join.keys.get(b, set())
        )
        for join in joins
    )
