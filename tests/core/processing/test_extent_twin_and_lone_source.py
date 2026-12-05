"""Two spans the extent election no longer ranks (seams 65 and 66 of
`docs/query_gen_simplification_audit_2026_10.md`).

- Twin regions (two live regions kept apart by the same spans) share one
  domain: it is built from the spans' dimension and holds both kinds of row,
  so neither twin is a region without a domain padded elsewhere.
- A domain's span padded elsewhere is owned where its other sources' copies
  meet. Its one other source, the row stream, is its own meet: it pads, and
  the per-flight aggregate's input below it pads only as a reader of the
  domain."""

import pytest

from tests.discovery.test_dimension_chain_oracle_laws import (
    _oracle,
    _sorted,
    draw_select,
)
from tests.helpers.planning import Spy
from tests.helpers.rows import fetch_rows
from trilogy import Dialects
from trilogy.core import graph as nx
from trilogy.core.models.keyspace import Keyspace
from trilogy.core.processing.v4_helper import extent_ownership, group_graph
from trilogy.core.processing.v4_helper.models import (
    ExtentOwnership,
    GroupAttrs,
    RootReason,
)

Election = tuple[ExtentOwnership, nx.DiGraph, dict[str, GroupAttrs], Keyspace]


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
    monkeypatch.setattr(group_graph, "elect_extent_owners", spy)
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(text)
    got = [tuple(r) for r in fetch_rows(executor, query)]
    assert _sorted(got) == _sorted(_oracle(rows, attrs, measures)), query
    (election,) = [e for e in spy.seen if e[0].owner_by_span]
    return election


def _row_stream(attrs: dict[str, GroupAttrs]) -> str:
    (gid,) = [g for g, a in attrs.items() if a.reason == RootReason.ROW_STREAM]
    return gid


def test_twin_regions_share_their_domain(monkeypatch: pytest.MonkeyPatch):
    """`{model_code}` (the model's own rows) and `{model_code, tail_num}`
    (kept by a completion) are both `~[model_code]`. The domain holds them
    both, so the row stream beside it pairs on solid keys."""
    ownership, _, attrs, keyspace = _elect(22, monkeypatch)
    span = "local.model_code"
    twins = keyspace.regions_of(frozenset({span}))
    assert len(twins) == 2
    assert attrs[ownership.owner_by_span[span]].reason == RootReason.REGION
    assert span not in ownership.permitted_for(_row_stream(attrs))


def test_a_lone_source_owns_the_span_it_pads(monkeypatch: pytest.MonkeyPatch):
    """`tail_num` is the domain's span, and also keeps unflown aircraft
    (`{aircraft_id, model_code}`, no domain) apart. Beside the domain, the
    row stream is the span's one other source, so it owns the span; the
    `group(seats) by id` between it and the per-flight aggregate's input
    pairs on solid keys."""
    ownership, graph, attrs, _ = _elect(148, monkeypatch)
    span = "local.tail_num"
    assert span in ownership.met
    stream = _row_stream(attrs)
    assert span in ownership.permitted_for(stream)
    (regroup,) = [
        g
        for g, a in attrs.items()
        if g in graph
        and span in a.output_concepts
        and stream in nx.ancestors(graph, g)
        and span not in a.members
    ]
    assert span not in ownership.permitted_for(regroup)
