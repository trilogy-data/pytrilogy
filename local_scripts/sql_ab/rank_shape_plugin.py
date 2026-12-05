"""pytest plugin: for each span the extent election still ranks, the region
keeping it apart and what kind of domain (if any) that region got in each
scope, so the ranked spans can be sorted by the rule that would retire them.

    RANK_SHAPE=/tmp/rs.jsonl PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p rank_shape_plugin tests ...

Per ranked span: `regions` (each live region holding it, with whether it has
rows of its own, whether another live region shares its spans (`twin`), and
the kinds its domains took, `none` where no scope gave it one), the owner and
the exposers.
"""

from __future__ import annotations

import json
import os

import pytest

_current: list[str] = [""]
_domains: list = []


def _region_entry(region, keyspace, domains) -> dict:
    kinds = sorted(
        {
            d.kind.value + ("" if d.bucket is None else ":bucket")
            for d in domains
            if d.region == region
        }
    )
    return {
        "region": region.describe(),
        "own_rows": region.has_own_rows,
        "twin": any(
            o is not region and o.spans == region.spans for o in keyspace.live_regions
        ),
        "kinds": kinds or ["none"],
    }


def pytest_configure(config) -> None:
    out = os.environ.get("RANK_SHAPE")
    if not out:
        return
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    path = f"{out}.{worker}.jsonl" if worker else out
    from election_census_plugin import _ranked_spans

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
        ranked = _ranked_spans(result, attrs, keyspace)
        if not ranked:
            return result
        domain_groups = {g for g, a in attrs.items() if a.extent_spans}
        rows = []
        for span in sorted(ranked):
            exposers = sorted(
                g
                for g, a in attrs.items()
                if g != "final" and span in {*a.output_concepts, *a.members}
            )
            regions = [r for r in keyspace.live_regions if span in r.spans]
            rows.append(
                {
                    "span": span,
                    "owner": result.owner_by_span.get(span),
                    "owner_is_domain": result.owner_by_span.get(span) in domain_groups,
                    "regions": [_region_entry(r, keyspace, _domains) for r in regions],
                    "completion": any(
                        span in r.live_completes for r in keyspace.live_regions
                    ),
                    "exposers": [
                        {
                            "gid": g,
                            "derivation": str(attrs[g].derivation),
                            "reason": str(attrs[g].reason),
                            "member": span in attrs[g].members,
                            "domain": bool(attrs[g].extent_spans),
                        }
                        for g in exposers
                    ],
                }
            )
        with open(path, "a") as fh:
            fh.write(json.dumps({"test": _current[0], "spans": rows}) + "\n")
        return result

    extent_ownership.elect_extent_owners = recording
    group_graph.elect_extent_owners = recording


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item) -> None:
    _current[0] = item.nodeid
