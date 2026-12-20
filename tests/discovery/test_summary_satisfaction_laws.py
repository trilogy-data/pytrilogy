"""`formal/Trilogy/Cover.lean` rule 10 (`gated_where_exact`), on the random
selects of `test_oracle_sweep_laws.py`: a select whose every aggregate the
summary stores, and whose every condition is a key atom or a gate on a stored
aggregate, is a function of the summary's rows. The oracle sweep holds each
answer right; this holds that such a select reads the summary and never the
trees."""

import pytest

from tests.discovery.test_oracle_sweep_laws import (
    executor,
    parts,
    same_rows,
    shape,
)

# the summary's grain and what it determines
KEY_COLUMNS = {"city", "species", "tree_form"}
# `Cover.Rolled`: the aggregates `tree_summary` stores a partial of
STORED = {"count", "sum", "min", "max", "bool_or", "bool_and"}
SEEDS = 1500


def key_condition(c: tuple) -> bool:
    """`Cover.Cond`: key atoms and gates on stored aggregates."""
    kind = c[0]
    if kind in ("row", "null", "in"):
        return c[1] in KEY_COLUMNS
    if kind in ("gate", "gate_in"):
        return c[1] in STORED
    return all(key_condition(arm) for arm in c[1:])


def stored_target(t: tuple) -> bool:
    kind = t[0]
    if kind == "nested":
        return t[2] in STORED
    return t[1] in STORED and (kind != "filtered" or key_condition(t[2]))


def covered(seed: int) -> bool:
    _, targets, where, having = parts(seed)
    return (
        all(map(stored_target, targets))
        and (where is None or key_condition(where))
        and (having is None or having[0] == "out" or key_condition(having))
    )


# Covered selects the planner still answers from the trees: each a miss, never
# a wrong answer. A fix makes its seeds XPASS; delete them.
NESTED_UNDER_GATE = (
    "a nested aggregate under a WHERE gate: the gate pins the summary scan, "
    "and a value over its re-summed partials is not one of its columns"
)
BY_BESIDE_GATE = "a `by` aggregate beside a WHERE gate"
BY_OFF_GRAIN = (
    "a `by` aggregate off the select's grain: beside the summary's own "
    "rows, or under a WHERE on a key it does not group by"
)
GATE_BESIDE_FILTERED = (
    "a WHERE gate beside a filtered aggregate or a property of the key"
)
HAVING_BESIDE_GATE = "a HAVING gate beside a WHERE gate"
NESTED_BESIDE_FILTERED = "a nested aggregate beside a filtered one or under a WHERE"
HAVING_BESIDE_WHERE = "a HAVING gate beside a WHERE or a filtered aggregate"
# fmt: off
OPEN: dict[str, list[int]] = {
    NESTED_UNDER_GATE: [
        12, 37, 38, 43, 58, 93, 97, 110, 115, 131, 141, 152, 159, 196, 198, 230, 244,
        259, 275, 288, 310, 351, 366, 399, 420, 424, 436, 460, 462, 469, 488, 505,
        533, 539, 547, 562, 640, 646, 694, 711, 720, 724, 744, 758, 773, 788, 799,
        818, 821, 838, 857, 860, 882, 892, 897, 948, 973, 979, 1054, 1071, 1121, 1151,
        1155, 1157, 1214, 1222, 1248, 1259, 1268, 1299, 1340, 1345, 1347, 1379, 1382,
        1391, 1398, 1401, 1406, 1409, 1443, 1445, 1449,
    ],
    BY_BESIDE_GATE: [
        16, 60, 90, 263, 294, 298, 409, 514, 553, 634, 729, 803, 829, 1009, 1040,
        1064, 1083, 1094, 1138, 1491,
    ],
    BY_OFF_GRAIN: [
        45, 114, 146, 166, 355, 438, 500, 507, 677, 794, 796, 804, 833, 928, 964,
        1052, 1130, 1212, 1218, 1223, 1231, 1239, 1417, 1446,
    ],
    GATE_BESIDE_FILTERED: [
        50, 143, 229, 318, 566, 572, 582, 672, 722, 723, 893, 924, 925, 1075, 1087,
        1162, 1251, 1306, 1412, 1419,
    ],
    HAVING_BESIDE_GATE: [
        76, 82, 91, 375, 439, 477, 512, 636, 703, 714, 784, 809, 959, 998, 1112, 1194,
        1300, 1317,
    ],
    NESTED_BESIDE_FILTERED: [
        98, 1051, 1266,
    ],
    HAVING_BESIDE_WHERE: [
        129, 304, 363, 606, 658, 693, 735, 791, 807, 885, 957, 1153, 1201, 1228, 1234,
        1334, 1432,
    ],
}
# fmt: on

OPEN_SEEDS = {seed: reason for reason, seeds in OPEN.items() for seed in seeds}


def _reads_trees(sql: str) -> bool:
    return 'as "trees"' in sql


@pytest.mark.parametrize(
    "seed",
    [
        pytest.param(
            seed,
            marks=(
                [pytest.mark.xfail(strict=True, reason=OPEN_SEEDS[seed])]
                if seed in OPEN_SEEDS
                else []
            ),
        )
        for seed in range(SEEDS)
        if covered(seed)
    ],
)
def test_covered_select_reads_the_summary(seed: int):
    query, expected = shape(seed)
    sql = executor("summary").generate_sql(query)[-1]
    assert not _reads_trees(sql), f"{query}\n{sql}"
    rows = executor("summary").execute_raw_sql(sql).fetchall()
    assert same_rows(rows, expected), f"{query}\n{sql}"


@pytest.mark.parametrize("seed", sorted(OPEN_SEEDS))
def test_open_select_answers_as_the_oracle(seed: int):
    query, expected = shape(seed)
    sql = executor("summary").generate_sql(query)[-1]
    rows = executor("summary").execute_raw_sql(sql).fetchall()
    assert same_rows(rows, expected), f"{query}\n{sql}"


@pytest.mark.parametrize(
    "query",
    [
        # a column finer than the summary beside the filtered aggregate
        (
            "select city, species, count_distinct(tag) as v0,"
            " count(tree_id ? species = 'Acer') as v1;"
        ),
        # an aggregate the summary does not store beside the nested one
        "select tree_form, avg(height) as v0, max(sum(height) by city, species) as v1;",
        # a gate the summary does not store
        (
            "select city, species, count(tree_id ? city = 'A') as v0"
            " where avg(height) by city, tree_form in (4, 2);"
        ),
        # a set the WHERE reads, fed off the trees
        (
            "select tree_form, max(sum(height) by species) as v0"
            " where city in (city ? max(height) by city != 1);"
        ),
    ],
)
def test_summary_is_not_read_beside_the_trees(query: str):
    """An own-grain filtered aggregate, or a partial beside columns its grain
    determines, is read off the summary only where the rest of the select
    rides its scan: beside a trees scan it is a join more, not a scan fewer."""
    sql = executor("summary").generate_sql(query)[-1]
    assert _reads_trees(sql) and "tree_summary" not in sql, sql


def test_open_seeds_are_covered():
    assert all(seed < SEEDS and covered(seed) for seed in OPEN_SEEDS)


@pytest.mark.parametrize(
    "condition,expected",
    [
        (("row", "species", "=", "Acer"), True),
        (("null", "tree_form", True), True),
        (("row", "tag", "=", "x"), False),
        (("row", "height", ">", 2), False),
        (("gate", "sum", ["city"], ">", 5), True),
        (("gate", "avg", ["city"], ">", 5), False),
        (("gate_in", "count_distinct", [], [1, 2]), False),
        (("not", ("or", ("in", "city", ["B"]), ("null", "height", False))), False),
        (("and", ("in", "city", ["B"]), ("not", ("gate", "min", [], "<", 3))), True),
    ],
)
def test_key_condition(condition: tuple, expected: bool):
    assert key_condition(condition) is expected


@pytest.mark.parametrize(
    "target,expected",
    [
        (("agg", "count"), True),
        (("agg", "avg"), False),
        (("by", "max", ["city"]), True),
        (("nested", "sum", "count", ["city", "species"]), True),
        (("nested", "count", "count_distinct", ["city"]), False),
        (("filtered", "sum", ("row", "city", "=", "A")), True),
        (("filtered", "sum", ("row", "height", ">", 2)), False),
    ],
)
def test_stored_target(target: tuple, expected: bool):
    assert stored_target(target) is expected
