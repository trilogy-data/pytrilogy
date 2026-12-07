"""A completion-kept span (a partial source beside one holding every member)
is owned where its sources meet, as any other elected span: the first exposer
that is or reads every ROOT exposer. Where no one exposer reads them all, it
has no owner and each branch pads it (seam 76 of
`docs/query_gen_simplification_audit_2026_10.md`; seam 64's completion rule is
gone)."""

import random

from tests.discovery.test_global_fallback_oracle_laws import shape
from tests.engine.test_completion_lookup_owner import MODEL as NOTES
from tests.helpers.planning import Spy, plan
from tests.helpers.rows import executor_for, fetch_rows, normalize_numbers
from tests.unnest import test_unnest_filter_laws as unnest
from trilogy.core.enums import Derivation
from trilogy.core.processing.v4_helper import extent_ownership, group_graph
from trilogy.core.processing.v4_helper.constants import FINAL_NODE_ID
from trilogy.core.processing.v4_helper.models import ExtentOwnership, RootReason


def _ownership(model: str, query: str) -> tuple[ExtentOwnership, dict]:
    info, _ = plan(model, query)
    ownership = info.group_attrs[FINAL_NODE_ID].extent_ownership
    assert ownership is not None
    return ownership, info.group_attrs


def test_the_row_stream_an_aggregate_reads_owns_the_span():
    query = "select cust_id, note, sum(amount) as s;"
    ownership, attrs = _ownership(NOTES, query)
    owner = ownership.sinks["local.cust_id"]
    assert attrs[owner].reason == RootReason.ROW_STREAM
    rows = fetch_rows(executor_for(NOTES), query)
    assert sorted(rows, key=str) == [(1, "vip", 5), (2, None, 9), (3, None, 1)]


def test_streams_nothing_reads_together_each_pad_the_span():
    """The trees' row stream and the species dimension both expose `genus`,
    and neither reads the other: no exposer is their meet, so each pads its
    own copy, and the rows hold."""
    model, query, expected, _ = shape(46)
    ownership, _ = _ownership(model, query)
    assert "local.genus" in ownership.unowned
    rows = fetch_rows(executor_for(model), query)
    assert normalize_numbers(rows) == normalize_numbers(expected)


def test_an_element_gate_keeps_the_trees_with_an_empty_list(monkeypatch):
    """`sightings` lacks species `enrichment` holds, so `species` is
    completion-kept. Its one source is the trees' row stream, which owns it,
    so the count reading the row stream and the unnest of its lists does not
    extend it. The unnest is a slice of the trees' rows (partial on
    `tree_id`), not a fact referencing the species: the gate keeps a tree its
    city passes whatever its list holds."""
    spy = Spy(
        extent_ownership.elect_extent_owners,
        lambda ownership, _, attrs, *args, **kwargs: (ownership, attrs),
    )
    monkeypatch.setattr(group_graph, "elect_extent_owners", spy)
    data = unnest.random_data(4)
    executor = unnest._executor("licensed", data)
    query = "select species, count(tree_id) as n where ecoregion_id > 1 or city = 'B';"
    rows = sorted(tuple(r) for r in executor.execute_text(query)[-1].fetchall())
    (ownership, attrs), *_ = [(o, a) for o, a in spy.seen if "local.species" in o.sinks]
    assert attrs[ownership.sinks["local.species"]].derivation == Derivation.ROOT
    passing = random.Random(4)
    _, test = unnest.predicates(passing)[3]
    assert rows == unnest.SHAPES["count_by_species"][1](unnest.kept_trees(data, test))
    assert {"elm", "oak"} <= {species for species, _ in rows}
