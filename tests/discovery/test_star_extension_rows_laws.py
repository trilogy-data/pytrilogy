"""Every select of one to three dimensions and a measure over the star of
`star_oracle.py`, and random ones with a WHERE and up to three measures. On the
planner before #1410 about a fifth of the random selects were wrong on a
surrogate-keyed airport, and about half of the grid."""

import random
from collections.abc import Iterator
from copy import deepcopy
from functools import cache
from itertools import combinations, islice, product

import pytest

from tests.helpers.star_oracle import (
    ACROSS,
    DECLARED,
    MEASURES,
    ONE_UNMATCHED,
    SHARED_VALUES,
    WHERES,
    assert_matches_oracle,
    star_executor,
)
from trilogy import Environment, Executor

DIMS = [
    "o_name",
    "o_city",
    "o_code",
    "d_name",
    "d_city",
    "d_code",
    "mname",
    "model",
    "year",
    "tail",
]
SEEDS = [*range(3000), 5416, 5809]
SHARED_SEEDS = range(400)
Shape = tuple[list[str], list[str], str]


def grid() -> Iterator[tuple[tuple[str, ...], str]]:
    for size in (1, 2, 3):
        for dims in combinations(DIMS, size):
            for measure in MEASURES:
                yield dims, measure
    for dims in combinations(DIMS, 4):
        yield dims, "count(id)"
        yield dims, "count(o_code)"


def across() -> Iterator[tuple[tuple[str, ...], tuple[str, ...], str]]:
    """A fifth of the selects of one or two dimensions, no measure or up to two,
    and a WHERE of ACROSS: every measure meets every WHERE."""
    measured = [(), *((m,) for m in MEASURES)]
    measured += [("count(tail)", "count(o_code)"), ("sum(w)", "count(model)")]
    grouped = [(d,) for d in DIMS] + list(combinations(DIMS, 2))
    yield from islice(product(grouped, measured, ACROSS), 0, None, 5)


def shape(seed: int) -> Shape:
    rng = random.Random(seed)
    pool = DIMS if rng.random() < 0.85 else [*DIMS, "w", "id"]
    dims = rng.sample(pool, rng.choice([1, 2, 2, 3, 3, 4]))
    measures = rng.sample(list(MEASURES), rng.choice([0, 1, 1, 1, 2, 2, 3]))
    return dims, measures, rng.choice([""] * 4 + list(WHERES))


@cache
def parsed(declared: str, shared: bool) -> tuple[Executor, Environment]:
    executor = star_executor(declared, SHARED_VALUES if shared else ONE_UNMATCHED)
    return executor, deepcopy(executor.environment)


def fresh(declared: str, shared: bool = False) -> Executor:
    executor, pristine = parsed(declared, shared)
    executor.environment = deepcopy(pristine)
    return executor


@pytest.mark.parametrize("declared", list(DECLARED))
@pytest.mark.parametrize("dims, measure", list(grid()))
def test_every_member_is_a_row(
    dims: tuple[str, ...], measure: str, declared: str
) -> None:
    assert_matches_oracle(fresh(declared), list(dims), [measure], "")


@pytest.mark.parametrize("declared", list(DECLARED))
@pytest.mark.parametrize("dims, measures, where", list(across()))
def test_a_where_across_dimensions_keeps_its_members(
    dims: tuple[str, ...], measures: tuple[str, ...], where: str, declared: str
) -> None:
    assert_matches_oracle(fresh(declared), list(dims), list(measures), where)


@pytest.mark.parametrize("declared", list(DECLARED))
@pytest.mark.parametrize("seed", SEEDS)
def test_random_select_keeps_its_members(seed: int, declared: str) -> None:
    assert_matches_oracle(fresh(declared), *shape(seed))


@pytest.mark.parametrize("declared", list(DECLARED))
@pytest.mark.parametrize("dims, measure", list(islice(grid(), 0, None, 5)))
def test_members_sharing_a_value_are_one_row(
    dims: tuple[str, ...], measure: str, declared: str
) -> None:
    executor = fresh(declared, shared=True)
    assert_matches_oracle(executor, list(dims), [measure], "", SHARED_VALUES)


@pytest.mark.parametrize("declared", list(DECLARED))
@pytest.mark.parametrize("seed", SHARED_SEEDS)
def test_random_select_over_shared_values(seed: int, declared: str) -> None:
    executor = fresh(declared, shared=True)
    assert_matches_oracle(executor, *shape(seed), SHARED_VALUES)
