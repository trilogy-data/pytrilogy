"""A WHERE gate's group supplies the select's key (`species`) beside a value
by a property of it (`avg(height) by tree_form`): the FINAL bridges the two
through a ROOT holding both keys. The bridge supplies only those keys, so it
is the species lookup, not the trees joined to it and regrouped (seam 112).
A literal `in` list reads a count's 0 as `=` does (seam 104's kept case), and
plans the same."""

import pytest

from tests.discovery.test_oracle_sweep_laws import executor, normalize

SELECT = (
    "select species, avg(height) by tree_form as v0 "
    "where count_distinct(tag) by species {} having v0 > 1;"
)


def _final(sql: str) -> str:
    return sql[sql.rindex("\nSELECT") :]


@pytest.mark.parametrize("gate", ["= 2", "in (2, 5)"])
def test_a_gate_key_bridges_through_the_lookup(gate: str) -> None:
    exec = executor("base")
    sql = exec.generate_sql(SELECT.format(gate))[-1]
    assert "GROUP BY" not in _final(sql), sql
    rows = exec.execute_raw_sql(sql).fetchall()
    assert normalize(rows) == normalize([("Acer", 5.0)])


def test_membership_and_equality_gates_plan_alike() -> None:
    exec = executor("base")
    equal = exec.generate_sql(SELECT.format("= 2"))[-1]
    member = exec.generate_sql(SELECT.format("in (2, 5)"))[-1]
    assert _final(equal).count(" JOIN ") == _final(member).count(" JOIN ")
    assert equal.count(" as (\n") == member.count(" as (\n")
