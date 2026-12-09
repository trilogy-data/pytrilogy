"""A completion-kept span (a partial source beside one holding every member)
has no owner: its rows are the complete source's, so each scan exposing it
pads its own copy, alone, and every group reading those copies pairs on solid
keys (seam 83 of `docs/query_gen_simplification_audit_2026_10.md`; seam 76
owned it where its sources met)."""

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


def test_the_row_stream_an_aggregate_reads_pads_the_span_alone():
    query = "select cust_id, note, sum(amount) as s;"
    ownership, attrs = _ownership(NOTES, query)
    (source,) = ownership.completions["local.cust_id"]
    assert attrs[source].reason == RootReason.ROW_STREAM
    rows = fetch_rows(executor_for(NOTES), query)
    assert sorted(rows, key=str) == [(1, "vip", 5), (2, None, 9), (3, None, 1)]


def test_streams_nothing_reads_together_each_pad_the_span():
    """The trees' row stream and the species dimension both expose `genus`,
    and neither reads the other: each pads its own copy, and the rows
    hold."""
    model, query, expected, _ = shape(46)
    ownership, attrs = _ownership(model, query)
    sources = ownership.completions["local.genus"]
    assert {attrs[g].reason for g in sources} == {
        RootReason.ROW_STREAM,
        RootReason.ENTITY,
    }
    rows = fetch_rows(executor_for(model), query)
    assert normalize_numbers(rows) == normalize_numbers(expected)


def test_an_element_gate_keeps_the_trees_with_an_empty_list(monkeypatch):
    """`sightings` lacks species `enrichment` holds, so `species` is
    completion-kept. Its one source is the trees' row stream, which pads it
    alone, so the count reading the row stream and the unnest of its lists does not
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
    (ownership, attrs), *_ = [
        (o, a) for o, a in spy.seen if "local.species" in o.completions
    ]
    (source,) = ownership.completions["local.species"]
    assert attrs[source].derivation == Derivation.ROOT
    passing = random.Random(4)
    _, test = unnest.predicates(passing)[3]
    assert rows == unnest.SHAPES["count_by_species"][1](unnest.kept_trees(data, test))
    assert {"elm", "oak"} <= {species for species, _ in rows}
