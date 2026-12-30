"""Every select of one to three dimensions and a measure over the star of
`star_oracle.py`, and random ones with a WHERE and up to three measures. On the
planner before #1410 about a fifth of the random selects were wrong on a
surrogate-keyed airport, and about half of the grid."""

import random
from collections.abc import Iterator
from copy import deepcopy
from functools import cache
from itertools import combinations

import pytest

from tests.helpers.star_oracle import (
    DECLARED,
    MEASURES,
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
SEEDS = 3000
Shape = tuple[list[str], list[str], str]

# A strict xfail each: wrong rows on main too, but for the property-coded
# airport of 1520, 2239 and 2867. A fix takes its entry out.
OPEN_SEEDS = {
    *(87, 92, 119, 158, 165, 224, 259, 290, 397, 414, 431, 499, 500, 531, 572),
    *(618, 741, 749, 763, 899, 1013, 1043, 1099, 1118, 1233),
    *(1245, 1266, 1336, 1360, 1396, 1473, 1520, 1548, 1550, 1641, 1656, 1657),
    *(1672, 1697, 1726, 1741, 1826, 1859, 1880, 1938, 2083, 2151, 2181, 2239),
    *(2240, 2289, 2339, 2404, 2416, 2431, 2480, 2490, 2594, 2647),
    *(2661, 2786, 2867, 2900),
}
OPEN_DECLARED = {
    *((seed, "key") for seed in (52, 493, 1234, 1299, 1325, 1425, 1443, 2039)),
    *((s, d) for s in (1362, 2032) for d in ("property", "unique property")),
    *((1443, "property"), (1532, "property"), (1532, "unique property")),
}
# `<airport>, model, sum(w)` drops an aircraft no flight names; `count(id)`
# beside the same dimensions keeps it
DROPS_THE_UNFLOWN = {"sum(w)", "max(w)", "sum(group(seats) by id)"}
# `<city>, tail, max(seats)` adds a second row of no key
SPLITS_THE_KEYLESS = {"max(seats)", "count(model)"}
SPLIT_BESIDE_TAIL = {
    ("d_city",),
    ("o_city",),
    ("d_city", "year"),
    ("o_city", "year"),
    ("o_city", "d_name"),
    ("o_city", "d_city"),
    ("o_city", "d_code"),
    ("o_name", "d_city"),
    ("o_code", "d_city"),
}


def grid() -> Iterator[tuple[tuple[str, ...], str]]:
    for size in (1, 2, 3):
        for dims in combinations(DIMS, size):
            for measure in MEASURES:
                yield dims, measure
    for dims in combinations(DIMS, 4):
        yield dims, "count(id)"
        yield dims, "count(o_code)"


def is_open(dims: tuple[str, ...], measure: str) -> bool:
    if measure in DROPS_THE_UNFLOWN:
        roles = [d for d in dims if d[:2] in ("o_", "d_")]
        others = {*dims} - {*roles}
        return bool(roles) and others in ({"model"}, {"model", "mname"})
    beside = tuple(d for d in dims if d != "tail")
    return (
        measure in SPLITS_THE_KEYLESS and "tail" in dims and beside in SPLIT_BESIDE_TAIL
    )


def shape(seed: int) -> Shape:
    rng = random.Random(seed)
    pool = DIMS if rng.random() < 0.85 else [*DIMS, "w", "id"]
    dims = rng.sample(pool, rng.choice([1, 2, 2, 3, 3, 4]))
    measures = rng.sample(list(MEASURES), rng.choice([0, 1, 1, 1, 2, 2, 3]))
    return dims, measures, rng.choice([""] * 4 + list(WHERES))


def _marks(known_wrong: bool) -> list[pytest.MarkDecorator]:
    return [pytest.mark.xfail(strict=True, raises=AssertionError)] * known_wrong


def grid_cases() -> Iterator:
    for dims, measure in grid():
        yield pytest.param(dims, measure, marks=_marks(is_open(dims, measure)))


def seed_cases() -> Iterator:
    for seed in range(SEEDS):
        for declared in DECLARED:
            known = seed in OPEN_SEEDS or (seed, declared) in OPEN_DECLARED
            yield pytest.param(seed, declared, marks=_marks(known))


@cache
def parsed(declared: str) -> tuple[Executor, Environment]:
    executor = star_executor(declared)
    return executor, deepcopy(executor.environment)


def fresh(declared: str) -> Executor:
    executor, pristine = parsed(declared)
    executor.environment = deepcopy(pristine)
    return executor


@pytest.mark.parametrize("declared", list(DECLARED))
@pytest.mark.parametrize("dims, measure", list(grid_cases()))
def test_every_member_is_a_row(
    dims: tuple[str, ...], measure: str, declared: str
) -> None:
    assert_matches_oracle(fresh(declared), list(dims), [measure], "")


@pytest.mark.parametrize("seed, declared", list(seed_cases()))
def test_random_select_keeps_its_members(seed: int, declared: str) -> None:
    assert_matches_oracle(fresh(declared), *shape(seed))
