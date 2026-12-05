"""A column a region domain carries is no span: FINAL reads it off whichever
group its cover ranks first, not off the domain because the domain carries it
(seam 67 of `docs/query_gen_simplification_audit_2026_10.md`)."""

from tests.discovery.test_dimension_chain_oracle_laws import (
    _assert_flight_values,
    _with_aircraftless_model,
    draw_select,
)
from trilogy import Dialects

SEED = 161


def test_a_carried_column_comes_off_the_read_of_its_span():
    """`model_maker`, which the model domain carries, and `tail_num`, its
    span, come off one read of the domain: FINAL does not regroup the domain
    twice and pair the copies back null-safely."""
    text, _, _, _, query = draw_select(SEED)
    assert {"tail_num", "model_maker"} <= set(query.replace(",", " ").split())
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(_with_aircraftless_model(text))
    final = executor.generate_sql(query)[-1].rsplit("SELECT", 1)[-1]
    assert "is not distinct from" not in final
    _assert_flight_values(SEED, _with_aircraftless_model)
