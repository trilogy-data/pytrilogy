"""A completion-kept span (a partial source beside one holding every member)
is not ranked: it is owned where the partial source meets rows holding every
member. That is the exposer reading every other. Where none does, it is the
one reading a column only that source binds, else the one reading the span off
a source binding it (seam 64 of
`docs/query_gen_simplification_audit_2026_10.md`)."""

import pytest

from tests.discovery.test_global_fallback_oracle_laws import shape
from tests.engine.test_completion_lookup_owner import MODEL as NOTES
from tests.helpers.planning import Spy, plan
from tests.helpers.rows import executor_for, fetch_rows, normalize_numbers
from tests.optimization.test_rule_soundness_laws import SPLIT
from trilogy.core.enums import Derivation
from trilogy.core.processing.v4_helper import extent_ownership, group_graph
from trilogy.core.processing.v4_helper.constants import FINAL_NODE_ID
from trilogy.core.processing.v4_helper.models import ExtentOwnership, RootReason


def _ownership(model: str, query: str) -> tuple[ExtentOwnership, dict]:
    info, _ = plan(model, query)
    ownership = info.group_attrs[FINAL_NODE_ID].extent_ownership
    assert ownership is not None
    return ownership, info.group_attrs


def test_the_exposer_reading_every_other_owns_the_span():
    ownership, attrs = _ownership(NOTES, "select cust_id, note, sum(amount) as s;")
    owner = ownership.owner_by_span["local.cust_id"]
    assert "local.cust_id" in ownership.joined
    assert attrs[owner].derivation == Derivation.AGGREGATE


@pytest.mark.parametrize("last", [max, min])
def test_the_group_reading_the_partial_source_owns_the_span(
    last, monkeypatch: pytest.MonkeyPatch
):
    """The trees' row stream and the species dimension both expose `genus`,
    and neither reads the other. The dimension reads `genus_a`, which only
    `genus_fits` binds: it joins the partial source, so it pads, whichever
    id the election would take last."""
    monkeypatch.setattr(extent_ownership, "max", last, raising=False)
    model, query, expected, _ = shape(46)
    ownership, attrs = _ownership(model, query)
    owner = ownership.owner_by_span["local.genus"]
    assert "local.genus" in ownership.joined
    assert attrs[owner].reason == RootReason.ENTITY
    assert "local.genus_a" in attrs[owner].members
    rows = fetch_rows(executor_for(model), query)
    assert normalize_numbers(rows) == normalize_numbers(expected)


@pytest.mark.parametrize("last", [max, min])
def test_the_group_reading_the_span_off_its_source_owns_it(
    last, monkeypatch: pytest.MonkeyPatch
):
    """The row stream reading `notes` is a lookup, so it owns nothing. Of the
    WHERE's aggregate and its `returned` test, which both feed it and neither
    reads the other, the aggregate reads `cust_id` off `orders`; the test only
    carries it."""
    monkeypatch.setattr(extent_ownership, "max", last, raising=False)
    spy = Spy(
        extent_ownership.elect_extent_owners,
        lambda ownership, _, attrs, *args, **kwargs: (ownership, attrs),
    )
    monkeypatch.setattr(group_graph, "elect_extent_owners", spy)
    executor_for(SPLIT).generate_sql(
        "where (returned = true) or (sum(amount) by cust_id > 4) select note;"
    )
    (ownership, attrs), *_ = [
        (o, a) for o, a in spy.seen if "local.cust_id" in o.owner_by_span
    ]
    owner = ownership.owner_by_span["local.cust_id"]
    assert "local.cust_id" in ownership.joined
    assert attrs[owner].derivation == Derivation.AGGREGATE
