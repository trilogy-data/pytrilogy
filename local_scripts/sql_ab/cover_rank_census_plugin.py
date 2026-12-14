"""pytest plugin: which terms of the FINAL cover's rank ever pick a winner.

    COVER_RANK=/tmp/cover PYTHONPATH=local_scripts/sql_ab \\
        python -m pytest -p cover_rank_census_plugin tests ...

`final_cover.elect_cover` orders each concept's candidates by a tuple of
terms (`final_cover.ranked`). For every ordering of two or more candidates,
each term is dropped in turn; a term `decides` an election when the winner
moves without it. A term that never decides is a candidate for deletion,
never a verdict: ablate it and run the gates. Each worker writes
`<COVER_RANK>.<worker>.json`: per term, the elections it decided and a few
test ids.
"""

from __future__ import annotations

import atexit
import json
import os
from collections import Counter, defaultdict
from collections.abc import Callable
from typing import Any

import pytest

from trilogy.core.processing.v4_helper import final_cover

_out = os.environ.get("COVER_RANK")
_elections = Counter[str]()
_decided = Counter[int]()
_examples: dict[int, list[str]] = defaultdict(list)
_test = ""
_original = final_cover.ranked


def _ranked(candidates: list[str], rank: Callable[[str], tuple]) -> list[str]:
    best = _original(candidates, rank)
    if len(candidates) < 2:
        return best
    _elections["ranked"] += 1
    ranks = {gid: rank(gid) for gid in candidates}
    for term in range(len(ranks[best[0]])):
        without = _original(
            candidates, lambda gid, t=term: ranks[gid][:t] + ranks[gid][t + 1 :]
        )
        if without[0] != best[0]:
            _decided[term] += 1
            if len(_examples[term]) < 8 and _test not in _examples[term]:
                _examples[term].append(_test)
    return best


final_cover.ranked = _ranked  # type: ignore[assignment]


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item: Any) -> None:
    global _test
    _test = item.nodeid


def _dump() -> None:
    if not _out:
        return
    worker = os.environ.get("PYTEST_XDIST_WORKER", "main")
    with open(f"{_out}.{worker}.json", "w") as handle:
        json.dump(
            {
                "elections": _elections["ranked"],
                "decided": dict(_decided),
                "examples": dict(_examples),
            },
            handle,
            indent=1,
        )


atexit.register(_dump)
