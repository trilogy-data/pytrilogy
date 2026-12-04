"""pytest plugin: for each span the extent election ranks that is a span of a
bucketless region domain (ROW_STREAM, BOUNDARY, RELATION, PADDED), which
exposers the domain's kind names as its leaf, and whether the ranked owner is
one of them.

    LEAF_CENSUS=/tmp/leaf.jsonl PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p leaf_census_plugin tests ...
"""

from __future__ import annotations

import json
import os

import pytest

_current: list[str] = [""]
_domains: list = []


def pytest_configure(config) -> None:
    out = os.environ.get("LEAF_CENSUS")
    if not out:
        return
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    path = f"{out}.{worker}.jsonl" if worker else out
    from trilogy.core.processing.v4_helper import (
        extent_ownership,
        group_graph,
        region_domains,
        root_partition,
    )

    decide = region_domains.decide_region_domains

    def recording_domains(*args, **kwargs):
        domains = decide(*args, **kwargs)
        _domains[:] = domains
        return domains

    root_partition.decide_region_domains = recording_domains
    elect = extent_ownership.elect_extent_owners

    def recording(group_graph_, attrs, keyspace, *args, **kwargs):
        result = elect(group_graph_, attrs, keyspace, *args, **kwargs)
        domain_groups = {g for g, a in attrs.items() if a.extent_spans}
        for d in _domains:
            if d.bucket is not None:
                continue
            for span in sorted(d.region.spans):
                owner = result.owner_by_span.get(span)
                if d.region not in keyspace.live_regions:
                    continue
                if (
                    owner is None
                    or owner in domain_groups
                    or owner in getattr(result, "leaves", ())
                ):
                    continue
                exposers = sorted(
                    g
                    for g, a in attrs.items()
                    if g != "final" and span in {*a.output_concepts, *a.members}
                )
                with open(path, "a") as fh:
                    fh.write(
                        json.dumps(
                            {
                                "test": _current[0],
                                "kind": d.kind.value,
                                "note": d.note.split(":")[0],
                                "label": d.label,
                                "span": span,
                                "owner": owner,
                                "exposers": [
                                    {
                                        "gid": g,
                                        "derivation": str(attrs[g].derivation),
                                        "reason": str(attrs[g].reason),
                                        "label": attrs[g].label,
                                        "member": span in attrs[g].members,
                                    }
                                    for g in exposers
                                ],
                            }
                        )
                        + "\n"
                    )
        return result

    extent_ownership.elect_extent_owners = recording
    group_graph.elect_extent_owners = recording


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item) -> None:
    _current[0] = item.nodeid
