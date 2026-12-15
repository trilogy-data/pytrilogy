"""pytest plugin: per extent election, the completion spans each source pads
alone (`completions`), and the demanded spans a group exposes that no rule
names a holder or sources for (`unowned`, padded by every branch, as a span
never elected is), with the shape of each and its exposers.

    ELECTION_CENSUS=/tmp/election.jsonl PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p election_census_plugin tests ...

Since seam 66 nothing is ranked, and since seam 83 nothing meets: a region
span a rule cannot name one holder for has none. The `unowned` records are
the shapes to look at when a rule is proposed for them.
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


def _exposers(span: str, attrs) -> list[dict]:
    return [
        {
            "gid": g,
            "derivation": str(a.derivation),
            "reason": str(a.reason),
            "depth": str(a.depth_label),
            "member": span in a.members,
            "domain": bool(a.extent_spans),
        }
        for g, a in sorted(attrs.items())
        if g != "__final__" and span in {*a.output_concepts, *a.members}
    ]


def pytest_configure(config) -> None:
    out = os.environ.get("ELECTION_CENSUS")
    if not out:
        return
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    path = f"{out}.{worker}.jsonl" if worker else out
    from trilogy.core.processing.v4_helper import (
        extent_ownership,
        group_graph_contracts,
    )

    original = extent_ownership.elect_extent_owners

    def recording(group_graph_, attrs_, keyspace, *args, **kwargs):
        result = original(group_graph_, attrs_, keyspace, *args, **kwargs)
        rules = {"completions": frozenset(result.completions)}
        unowned = {
            s
            for s in keyspace.output_demanded_spans - result.spans
            if _exposers(s, attrs_)
        }
        if not (unowned or any(rules.values())):
            return result
        record = {
            "test": _current[0],
            **{name: sorted(spans) for name, spans in rules.items()},
            "unowned": [
                {
                    "span": s,
                    "shape": _shape(s, keyspace),
                    "exposers": _exposers(s, attrs_),
                }
                for s in sorted(unowned)
            ],
        }
        with open(path, "a") as fh:
            fh.write(json.dumps(record) + "\n")
        return result

    extent_ownership.elect_extent_owners = recording
    group_graph_contracts.elect_extent_owners = recording


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item) -> None:
    _current[0] = item.nodeid
