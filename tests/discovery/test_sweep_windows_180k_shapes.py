"""Reduced shapes of the `windows` family's 100,000-180,000 sweep, each wrong
or raising on main (0.3.557).

- `formal/Trilogy/SelectGrain.lean` (`select_set_reads_kept_rows`,
  `having_set_reads_kept_rows`): one set address written in the WHERE and in
  a select target or the HAVING names two sets, the WHERE's over every row
  and the other over the rows the WHERE kept. The select's copy read the
  WHERE's (124103), and predicate pushdown took a membership a parent states
  over the WHERE's set as already applied, dropping the HAVING (154543).
- `formal/Trilogy/SelectGrain.lean` (`having_restated_where_recounts`): the
  HAVING's semijoin restated the WHERE over the rows the WHERE kept, so a
  WHERE aggregate read only those (126365; 95045 and 51466 before it).
- A filter planned standalone under a WHERE aggregate kept the select's
  grain, and on the summary paired with rows the summary does not hold
  (136364, a keyless join).

Rows checked by hand against `test_oracle_sweep_laws.ROWS`: a1 (A, Acer, 3,
x), a2 (A, Acer, NULL, y), a3 (A, Quercus, 5, x), a4 (A, Ulmus, NULL, x), b1
(B, Acer, 7, y), b2 (B, Tilia, 2, x); Tilia is the only linden."""

import pytest

from tests.discovery.test_oracle_sweep_laws import executor, normalize

CASES = [
    # the WHERE keeps all but b2; the select's set over those is {y}
    (
        (
            "select tag, min(height ? tag in (tag ? city = 'B')) as v0 where"
            " species != 'Tilia' or (tag in (tag ? city = 'B') and count(tree_id)"
            " by * > 10);"
        ),
        [("x", None), ("y", 7)],
    ),
    # the WHERE reads count by * over all six rows; Quercus's min 5 != 6
    (
        (
            "select tree_id where min(height) by species != count(tree_id) by *"
            " having species in (species ? species != 'zz');"
        ),
        [("a1",), ("a2",), ("a3",), ("b1",), ("b2",)],
    ),
    # the WHERE keeps b2 alone, whose height 2 is not > 2: the HAVING's set
    # over it is empty
    (
        (
            "select city, max(height) as v2 where tree_form = 'linden' and city in"
            " (city ? height > 2) having city in (city ? height > 2);"
        ),
        [],
    ),
    (
        (
            "select city where species = 'Tilia' and city in (city ? height > 2)"
            " having city in (city ? height > 2);"
        ),
        [],
    ),
    # kept a1, a3, b1; Acer is in both cities; the running max is 7 from B on
    (
        (
            "select city, max(max(height)) over (order by city desc nulls last) as v1"
            " where (height between 3 and 7 and city in (city ? species in ('Acer',"
            " 'Ulmus'))) having city in (city ? species in ('Acer', 'Ulmus'));"
        ),
        [("A", 7), ("B", 7)],
    ),
    # avg by * is positive, so the set is A, Ulmus's city
    (
        (
            "select tree_id, city in (city ? species = 'Ulmus') as v0 where"
            " avg(height) by * > 0;"
        ),
        [
            ("a1", True),
            ("a2", True),
            ("a3", True),
            ("a4", True),
            ("b1", False),
            ("b2", False),
        ],
    ),
]


@pytest.mark.parametrize("query,expected", CASES)
@pytest.mark.parametrize("model", ["base", "summary"])
def test_sweep_windows_180k_shape(model: str, query: str, expected: list):
    sql = executor(model).generate_sql(query)[-1]
    rows = executor(model).execute_raw_sql(sql).fetchall()
    assert normalize(rows) == normalize(expected), sql
