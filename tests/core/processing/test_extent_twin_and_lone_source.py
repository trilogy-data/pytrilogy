"""Two spans the extent election no longer ranks (seams 65 and 66 of
`docs/query_gen_simplification_audit_2026_10.md`).

- Twin regions (two live regions kept apart by the same spans) share one
  domain: it is built from the spans' dimension and holds both kinds of row,
  so neither twin is a region without a domain padded elsewhere.
- A domain's span is padded by the domain alone, even where it also keeps a
  region without a domain apart (seam 81): that region's rows are the
  domain's. Where it carries a shown value (seam 75), it has a domain of its
  own."""

import pytest

from tests.discovery.test_dimension_chain_oracle_laws import (
    _oracle,
    _sorted,
    draw_select,
)
from tests.helpers.planning import GroupScopes, Spy, group_scopes
from tests.helpers.rows import fetch_rows
from trilogy import Dialects
from trilogy.core import graph as nx
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.v4_helper import extent_ownership, group_graph_contracts
from trilogy.core.processing.v4_helper.constants import FINAL_NODE_ID
from trilogy.core.processing.v4_helper.models import (
    ExtentOwnership,
    GroupAttrs,
    RootReason,
)

Election = tuple[
    ExtentOwnership, nx.DiGraph, dict[str, GroupAttrs], Keyspace, GroupScopes
]


def _elect(seed: int, monkeypatch: pytest.MonkeyPatch) -> Election:
    text, rows, attrs, measures, query = draw_select(seed)
    spy = Spy(
        extent_ownership.elect_extent_owners,
        lambda ownership, graph, attrs_, keyspace, *args, **kwargs: (
            ownership,
            graph,
            attrs_,
            keyspace,
        ),
    )
    monkeypatch.setattr(group_graph_contracts, "elect_extent_owners", spy)
    scopes = group_scopes(monkeypatch)
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(text)
    got = [tuple(r) for r in fetch_rows(executor, query)]
    assert _sorted(got) == _sorted(_oracle(rows, attrs, measures)), query
    ((ownership, graph, attrs_, keyspace),) = [e for e in spy.seen if e[0].holders]
    return ownership, graph, attrs_, keyspace, scopes


def _row_stream(attrs: dict[str, GroupAttrs]) -> str:
    (gid,) = [g for g, a in attrs.items() if a.reason == RootReason.ROW_STREAM]
    return gid


def test_twin_regions_share_their_domain(monkeypatch: pytest.MonkeyPatch):
    """`{model_code}` (the model's own rows) and `{model_code, tail_num}`
    (kept by a completion) are both `~[model_code]`. The domain holds them
    both, so the row stream beside it pairs on solid keys."""
    ownership, _, attrs, keyspace, scopes = _elect(22, monkeypatch)
    span = "local.model_code"
    twins = keyspace.regions_of(frozenset({span}))
    assert len(twins) == 2
    holders = ownership.holders_of(span)
    assert holders and all(attrs[h].reason == RootReason.REGION for h in holders)
    assert _row_stream(attrs) in scopes.held(ownership, span)


def test_a_domain_span_is_padded_by_its_domain_alone(
    monkeypatch: pytest.MonkeyPatch,
):
    """`tail_num` is the domain's span, and also keeps unflown aircraft
    (`{aircraft_id, model_code}`, no domain) apart. That region carries no
    shown value, so the domain's rows are its rows too: the span is not also
    held by any other group, and neither the row stream nor the `group(seats) by id` reading it
    pads a copy."""
    ownership, graph, attrs, _, scopes = _elect(79, monkeypatch)
    span = "local.tail_num"
    assert span in ownership.held_spans
    exposers = {
        gid
        for gid, a in attrs.items()
        if gid in graph and span in a.output_concepts and not a.extent_spans
    }
    assert exposers and exposers <= scopes.held(ownership, span)


def test_an_unflown_aircraft_a_model_attribute_reads_is_its_own_domain(
    monkeypatch: pytest.MonkeyPatch,
):
    """Beside `model_name`, the unflown aircraft's row (`{aircraft_id,
    model_code}`, kept apart by `tail_num`) carries a shown value, so the
    region is a row of the statement with a domain of its own, and the row
    stream pads no copy of it."""
    ownership, _, attrs, keyspace, scopes = _elect(148, monkeypatch)
    span = "local.tail_num"
    (region,) = keyspace.regions_of(frozenset({span}))
    assert keyspace.carries_output(region)
    assert any(a.extent_spans == region.spans for a in attrs.values())
    assert span in ownership.held_spans
    assert _row_stream(attrs) in scopes.held(ownership, span)


def test_domains_sharing_a_span_each_hold_it(monkeypatch: pytest.MonkeyPatch):
    """`{tail_num}` and `{model_code, tail_num}` each have a domain, and both
    hold `tail_num` (seam 86): a group reading either reads its rows, so two
    groupings beside different domains share one padded join."""
    ownership, graph, attrs, _, scopes = _elect(224, monkeypatch)
    span = "local.tail_num"
    holders = ownership.holders_of(span)
    assert len(holders) == 2
    assert all(attrs[h].reason == RootReason.REGION for h in holders)
    readers = {
        g
        for g in graph
        if g != FINAL_NODE_ID and (g in holders or holders & nx.ancestors(graph, g))
    }
    assert readers - holders
    assert readers <= scopes.reads(ownership, span)
