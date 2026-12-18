"""Reduced shapes of the `joins` seeds 0.3.590 closed, each failing on main.

- 277059 (`Rowsets.stand_in_keeps_its_relation`): an aggregate grouped at
  `r.species, t.w0` stood in for `r` beside `t` and met `t`'s rows on `t.w0`
  alone, though only `r.tree_form` pairs the two.
- 250095 (`Rowsets.grainless_boundary_is_no_constant`): `r` showing a filtered
  value alone claims no grain; read as one row, FINAL skipped the WHERE on it.
- 255598, 275742 (`Filters.set_and_value_of_one_address`): `count(k ? c)`
  under `where k in (k ? c)` named the set's subselect as a table.

Rows checked by hand against `test_oracle_sweep_laws.ROWS`: a1 (A, Acer, 3,
x), a2 (A, Acer, NULL, y), a3 (A, Quercus, 5, x), a4 (A, Ulmus, NULL, x), b1
(B, Acer, 7, y), b2 (B, Tilia, 2, x); Acer and Quercus are broadleaf, Tilia
linden, Ulmus has no form."""

import pytest

from tests.discovery.test_oracle_sweep_laws import BASE, SUMMARY, normalize
from trilogy import Dialects

SPECIES_COUNTS = (
    "with r as select species, tree_form; "
    "with t as select tree_form, species, count(tree_id) as w0; "
)
RANKED = (
    "select t.tree_form, t.w0, r.species, rank r.species over t.tree_form "
    "order by max(t.w0) by t.tree_form, t.w0, r.species asc as p0 "
    "equal join r.tree_form = t.tree_form"
)
NULL_FORMS = (
    "with r as select city, species ? tree_form is null as v0; "
    "rowset t <- select city, max(height) as w0 where species != 'Acer'; "
)
KEPT = "where tree_id in (tree_id ? height is not null)"

CASES = [
    (
        SPECIES_COUNTS + RANKED + ";",
        [
            ("broadleaf", 1, "Acer", 1),
            ("broadleaf", 1, "Quercus", 1),
            ("broadleaf", 3, "Acer", 3),
            ("broadleaf", 3, "Quercus", 3),
            ("linden", 1, "Tilia", 1),
            (None, 1, "Ulmus", 1),
        ],
    ),
    (
        SPECIES_COUNTS + RANKED + " where r.tree_form = 'broadleaf' or t.w0 = 10;",
        [
            ("broadleaf", 1, "Acer", 1),
            ("broadleaf", 1, "Quercus", 1),
            ("broadleaf", 3, "Acer", 3),
            ("broadleaf", 3, "Quercus", 3),
        ],
    ),
    (
        NULL_FORMS + "select t.city, r.v0, max(t.w0) by t.city as p0 "
        "equal join r.city = t.city where r.v0 is null;",
        [("A", None, 5), ("B", None, 2)],
    ),
    (
        NULL_FORMS + "select t.city, r.v0, t.w0, max(t.w0) by t.city as p0 "
        "equal join r.city = t.city where r.v0 = 'zz' or r.v0 is null;",
        [("A", None, 5, 5), ("B", None, 2, 2)],
    ),
    (
        f"select city, count(tree_id ? height is not null) as v0 {KEPT};",
        [("A", 2), ("B", 2)],
    ),
    (
        (
            "select city, height > 2 as big, "
            f"count(tree_id ? height is not null) as v0 {KEPT};"
        ),
        [("A", True, 2), ("B", False, 1), ("B", True, 1)],
    ),
]


@pytest.mark.parametrize("query,expected", CASES)
@pytest.mark.parametrize("model", ["base", "summary"])
def test_joins_stand_in_shape(model: str, query: str, expected: list):
    exec = Dialects.DUCK_DB.default_executor()
    exec.parse_text(BASE + (SUMMARY if model == "summary" else ""))
    sql = exec.generate_sql(query)[-1]
    rows = exec.execute_raw_sql(sql).fetchall()
    assert normalize(rows) == normalize(expected), sql
