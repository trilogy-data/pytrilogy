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
THREE_WAY = "o_name = 'Vern' or d_name = 'Whis' or mname = 'm2'"
Shape = tuple[list[str], list[str], str]

# A strict xfail each: wrong rows on main too. A fix takes its entry out.
OPEN_SEEDS = {
    *(92, 119, 224, 259, 290, 397, 414, 431, 499, 500, 572, 618, 741),
    *(1013, 1043, 1099, 1233, 1266, 1360, 1548, 1550, 1641, 1656, 1657, 1672),
    *(1697, 1726, 1741, 1826, 1859, 1938, 2083, 2151, 2240, 2289, 2404, 2416),
    *(2490, 2594, 2647, 2786, 2900, 5809),
}
OPEN_DECLARED = {
    *((seed, "key") for seed in (52, 493, 1234, 1325, 1425, 2039, 5416)),
    *((1532, "property"), (1532, "unique property")),
}
# `<model>, tail, count(d_code)` loses the model no aircraft has
OPEN_ACROSS = {
    (("mname", "tail"), ("count(o_code)",), THREE_WAY),
    (("model", "tail"), ("count(tail)", "count(o_code)"), THREE_WAY),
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


def across() -> Iterator[tuple[tuple[str, ...], tuple[str, ...], str]]:
    """A fifth of the selects of one or two dimensions, no measure or up to two,
    and a WHERE of ACROSS: every measure meets every WHERE."""
    measured = [(), *((m,) for m in MEASURES)]
    measured += [("count(tail)", "count(o_code)"), ("sum(w)", "count(model)")]
    grouped = [(d,) for d in DIMS] + list(combinations(DIMS, 2))
    yield from islice(product(grouped, measured, ACROSS), 0, None, 5)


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


def across_cases() -> Iterator:
    for case in across():
        yield pytest.param(*case, marks=_marks(case in OPEN_ACROSS))


def seed_cases() -> Iterator:
    for seed in SEEDS:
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


@pytest.mark.parametrize("declared", list(DECLARED))
@pytest.mark.parametrize("dims, measures, where", list(across_cases()))
def test_a_where_across_dimensions_keeps_its_members(
    dims: tuple[str, ...], measures: tuple[str, ...], where: str, declared: str
) -> None:
    assert_matches_oracle(fresh(declared), list(dims), list(measures), where)


@pytest.mark.parametrize("seed, declared", list(seed_cases()))
def test_random_select_keeps_its_members(seed: int, declared: str) -> None:
    assert_matches_oracle(fresh(declared), *shape(seed))
