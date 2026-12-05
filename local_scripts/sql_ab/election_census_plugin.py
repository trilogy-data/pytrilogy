"""pytest plugin: per extent election, which shape each ranked span is and
which of the order's steps (`extent_ownership.ELECTION_STEPS`) decides its
owner, whether the id does (`reversed_id`), and which ranked spans have no
group downstream of every other exposer.

    ELECTION_CENSUS=/tmp/election.jsonl PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p election_census_plugin tests ...

A span is ranked when the ranking picked an owner for it, which includes a
domain's span that also pads where a region without a domain needs it: the
domain then overwrites the ranked owner in `owner_by_span`, but the owner's
ancestors keep their permission to pad. So a term is judged on `permitted` as
well as `owner_by_span`. A step whose ablation moves neither over the suite
decides no plan; one that moves either still needs a SQL A/B (`sqlcap.py`).
"""

from __future__ import annotations

import json
import os

import pytest

_current: list[str] = [""]


def _shape(span: str, keyspace) -> str:
    regions = [r for r in keyspace.live_regions if span in r.spans]
    if regions:
        if any(r.has_own_rows for r in regions):
            return "region with own rows"
        return "region kept by a completion"
    if span in keyspace.regions[0].live_completes:
        return "base-region completion"
    return "other"


def pytest_configure(config) -> None:
    out = os.environ.get("ELECTION_CENSUS")
    if not out:
        return
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    path = f"{out}.{worker}.jsonl" if worker else out
    from trilogy.core.processing.v4_helper import extent_ownership, group_graph

    original = extent_ownership.elect_extent_owners

    def recording(group_graph_, attrs, keyspace, *args, **kwargs):
        result = original(group_graph_, attrs, keyspace, *args, **kwargs)
        ranked = _ranked_spans(result, attrs, keyspace)
        if not ranked:
            return result
        moved = []
        for name, steps, total in _ablations(extent_ownership.ELECTION_STEPS):
            saved = extent_ownership.ELECTION_STEPS
            # the module's `max` shadows the builtin `_ExposerOrder.elect` reads
            extent_ownership.ELECTION_STEPS, extent_ownership.max = steps, total
            try:
                alt = original(group_graph_, attrs, keyspace, *args, **kwargs)
            finally:
                extent_ownership.ELECTION_STEPS = saved
                del extent_ownership.max
            if (alt.owner_by_span, alt.permitted) != (
                result.owner_by_span,
                result.permitted,
            ):
                moved.append(name)
        with open(path, "a") as fh:
            fh.write(
                json.dumps(
                    {
                        "test": _current[0],
                        "shapes": sorted({_shape(s, keyspace) for s in ranked}),
                        "moved": moved,
                        "without_a_downstream_exposer": sorted(
                            s
                            for s in ranked
                            if not _downstream_exposer(s, group_graph_, attrs)
                        ),
                        "incomparable": [
                            _incomparable(s, result, group_graph_, attrs, keyspace)
                            for s in sorted(ranked)
                            if not _downstream_exposer(s, group_graph_, attrs)
                        ],
                    }
                )
                + "\n"
            )
        return result

    extent_ownership.elect_extent_owners = recording
    group_graph.elect_extent_owners = recording


def _downstream_exposer(span: str, group_graph_, attrs) -> bool:
    """One group exposing `span` reads every other: the most-downstream term
    is then a fact of the graph, not a count of ancestors."""
    from trilogy.core import graph as nx
    from trilogy.core.processing.v4_helper.constants import FINAL_NODE_ID

    exposers = {
        g
        for g, a in attrs.items()
        if g != FINAL_NODE_ID and span in {*a.output_concepts, *a.members}
    }
    return any(exposers - {g} <= nx.ancestors(group_graph_, g) for g in exposers)


def _incomparable(span, result, group_graph_, attrs, keyspace) -> dict:
    from trilogy.core import graph as nx
    from trilogy.core.processing.v4_helper.constants import FINAL_NODE_ID

    exposers = sorted(
        g
        for g, a in attrs.items()
        if g != FINAL_NODE_ID and span in {*a.output_concepts, *a.members}
    )
    tops = [
        g
        for g in exposers
        if not any(g in nx.ancestors(group_graph_, o) for o in exposers if o != g)
    ]
    return {
        "span": span,
        "shape": _shape(span, keyspace),
        "owner": result.owner_by_span.get(span),
        "tops": [
            {
                "gid": g,
                "derivation": str(attrs[g].derivation),
                "depth": str(attrs[g].depth_label),
                "ancestors": len(nx.ancestors(group_graph_, g)),
                "reads_exposers": len(nx.ancestors(group_graph_, g) & set(exposers)),
                "member": span in attrs[g].members,
                "reads_final": FINAL_NODE_ID in group_graph_.successors(g),
            }
            for g in tops
        ],
    }


def _ranked_spans(result, attrs, keyspace) -> set[str]:
    # a domain holds every region its spans keep apart (twins share one)
    domains = {
        g: keyspace.regions_of(a.extent_spans)
        for g, a in attrs.items()
        if a.extent_spans
    }
    # a bucketless domain's leaf owns its spans as a domain group does
    leaves = result.leaves
    held = {r for twins in domains.values() for r in twins} | {
        r
        for r in keyspace.live_regions
        if r.spans
        & {span for span, owner in result.owner_by_span.items() if owner in leaves}
    }
    padded_elsewhere = frozenset().union(
        *(r.spans | r.live_completes for r in keyspace.live_regions if r not in held)
    )
    # a completion-kept span is owned where its partial source joins, and a
    # span one exposer reads every other of by that sink, unranked
    unranked = result.joined | result.sunk
    return {
        span
        for span, owner in result.owner_by_span.items()
        if span not in unranked
        and ((owner not in domains and owner not in leaves) or span in padded_elsewhere)
    }


def _ablations(steps):
    """Each step dropped, then the id's order reversed."""
    for name, _ in steps:
        yield f"no_{name}", tuple(s for s in steps if s[0] != name), max
    yield "reversed_id", steps, min


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item) -> None:
    _current[0] = item.nodeid
