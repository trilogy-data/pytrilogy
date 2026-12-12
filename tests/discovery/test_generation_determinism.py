import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from tests.discovery.test_oracle_filters_laws import shape6
from tests.discovery.test_oracle_nested_laws import shape8
from tests.discovery.test_oracle_rowsets_laws import shape7
from tests.discovery.test_oracle_sweep_laws import shape
from tests.discovery.test_rollup_resolution_laws import BASE
from trilogy import Dialects

REPO = Path(__file__).resolve().parents[2]

_COMPILE = """
import importlib
import sys
from tests.discovery.test_rollup_resolution_laws import BASE
from trilogy import Dialects

module, name = sys.argv[1].split(":")
generate = vars(importlib.import_module(module))[name]
for seed in map(int, sys.argv[2:]):
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(BASE)
    print(executor.generate_sql(generate(seed)[0])[-1])
    print("-- seed", seed)
"""


def _compile_with_hash_seed(
    hash_seed: str, seeds: list[int], generator: str = "test_oracle_joins_laws:shape9"
) -> str:
    return subprocess.run(
        [sys.executable, "-c", _COMPILE, f"tests.discovery.{generator}"]
        + list(map(str, seeds)),
        cwd=REPO,
        env={**os.environ, "PYTHONHASHSEED": hash_seed},
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def test_generation_ignores_hash_seed():
    # 439: a padded join key's FD block followed worklist (hash) order (1255)
    seeds = [439, 2, 11, 57]
    assert _compile_with_hash_seed("0", seeds) == _compile_with_hash_seed("1", seeds)


def test_concept_graph_walks_grain_keys_sorted():
    # a window's grain keys are a set: walked in hash order they ordered its
    # parents, and so the join of two filters beside its aggregate
    seeds, generator = [13457, 3571], "test_oracle_filters_laws:shape6"
    assert _compile_with_hash_seed("0", seeds, generator) == _compile_with_hash_seed(
        "137", seeds, generator
    )


def _anonymous(sql: str) -> str:
    """CTE names come from the session's name map, so they rightly follow
    what was planned before; everything else must not."""
    for i, name in enumerate(
        re.findall(r"^(\w+) as (?:MATERIALIZED )?\(", sql, re.MULTILINE)
    ):
        sql = re.sub(rf"\b{name}\b", f"cte{i}", sql)
    return sql


def _sql(query: str, prior: str | None = None) -> str:
    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(BASE)
    if prior:
        executor.generate_sql(prior)
    return _anonymous(executor.generate_sql(query)[-1])


_FILTERED = """select species, count(tree_id) ? tree_form is null as zz0,
tag ? species in (species ? min(height) by city <= 0) as zz1;"""

_FILTERED_BY_AGGREGATE = """select city, tag ? tree_form is null as zz
where avg(height) by species <= 10;"""

_ROWSET = """with rr as select tall,
max sum(height) order by min(height) asc nulls first, tall desc nulls first as v0,
count(tree_id) / (count(tree_id) by * - 2) as v1,
lead 2 sum(height) order by count(tree_id) desc nulls last, tall asc nulls first as v2
having v1 >= 3;
select rr.tall order by rr.tall desc nulls first limit 3;"""


@pytest.mark.parametrize(
    "query,prior",
    [
        # select column order sorted by parent CTE name
        (shape(100)[0], "select species;"),
        # coalesce argument order sorted by parent CTE name
        (shape6(75)[0], _FILTERED),
        # preserved join key side chosen by parent CTE name
        (shape6(156)[0], _FILTERED_BY_AGGREGATE),
        # a cached baseline kept the domain graph from before `r` existed
        (shape7(151)[0], _ROWSET),
        # a redefined rowset's body was built beside the outputs it replaces
        (shape8(91)[0], shape8(26)[0]),
        (shape7(351)[0], shape7(57)[0]),
    ],
)
def test_generation_ignores_prior_statements(query: str, prior: str):
    assert _sql(query, prior) == _sql(query)
