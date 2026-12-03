"""Seeds the nightly `Oracle sweep` found main regressed on (131421, 136182,
159332, 204180, 276188, 295277): `Missing source reference` for a filter whose
predicate the WHERE also states, beside an aggregate gate.

`JoinHoist` asked whether a hoisted dim's columns were still read by rendering
the child without the predicate it moves. The filter's CASE then read as
elided, held by the dim join itself (`filter_case_elided`), so the dim's column
looked unused; once the join moved, the CASE read a column no source had.

Rows checked by hand against `test_oracle_sweep_laws.ROWS`: the (city,
species) groups kept by `min(height) >= 2` are A's Acer and Quercus and B's
Acer and Tilia; only Tilia is a linden."""

import pytest

from tests.discovery.test_oracle_sweep_laws import executor, normalize

CASES = [
    (
        (
            "select species, tree_form, min(height ? tree_form = 'broadleaf') as v0"
            " where tree_form = 'broadleaf' and min(height) by city, species >= 2;"
        ),
        [("Acer", "broadleaf", 3), ("Quercus", "broadleaf", 5)],
    ),
    (
        (
            "select city, species, tree_form, max(height ? tree_form = 'linden') as v0"
            " where tree_form = 'linden' and avg(height) by species in (2, 1);"
        ),
        [("B", "Tilia", "linden", 2)],
    ),
]


@pytest.mark.parametrize("query,expected", CASES)
@pytest.mark.parametrize("model", ["base", "summary"])
def test_hoisted_dim_keeps_filter_column(model: str, query: str, expected: list):
    sql = executor(model).generate_sql(query)[-1]
    rows = executor(model).execute_raw_sql(sql).fetchall()
    assert normalize(rows) == normalize(expected), sql
