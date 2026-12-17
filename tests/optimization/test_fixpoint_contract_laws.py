"""The optimizer's WHERE-atom contract, as modeled in formal/Trilogy/Fixpoint.lean."""

import logging

import pytest

import trilogy.core.processing.v4_helper.materialized_rollups as rollups
import trilogy.core.processing.v4_helper.materialized_roots as roots
from trilogy import Dialects, Environment
from trilogy.constants import CONFIG
from trilogy.core.exceptions import OptimizationNonConvergence
from trilogy.core.models.build import concept as build_concept
from trilogy.core.optimization import build_optimization_rule_plan
from trilogy.core.optimizations import predicate_pushdown
from trilogy.core.optimizations.atom_contract import FACT_REMOVERS, REMOVERS

# A complete scan and two partial ones, each read in its own CTE: pushdown
# offers `tree_id is not null` to every scan, and the strip drops it from the
# ones whose tree_id cannot be NULL (issue #830).
PARTIAL_SCANS = """
key tree_id string;
key species string;
key genus string;
property tree_id.height_m float;
root datasource trees (tree_id: tree_id, species: species)
grain (tree_id) file `https://example.com/trees.parquet`;
root datasource enrichment (species: ~species, genus: ?genus)
grain (species) file `https://example.com/enrichment.parquet`;
root datasource heights (tree_id: ~tree_id, height_m: ?height_m)
grain (tree_id) file `https://example.com/heights.parquet`;
"""
QUERY = "select tree_id, height_m, genus where tree_id is not null;"

# A NULL key on the heights side keeps its join FULL, so the WHERE reads the
# coalesced tree_id and survives at the final CTE for pushdown to re-offer.
# Read as a bare lookup, heights is left-joined onto the trees (seam 57), so
# the height is read through a scalar.
NULL_KEYED_SCANS = PARTIAL_SCANS.replace("tree_id: ~tree_id", "tree_id: ~?tree_id")
SCALED_QUERY = "select tree_id, height_m * 2 -> h2, genus where tree_id is not null;"


def _sql(model: str = PARTIAL_SCANS, query: str = QUERY) -> str:
    env = Environment()
    env.parse(model)
    return Dialects.DUCK_DB.default_executor(environment=env).generate_sql(query)[-1]


def _ungate(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(predicate_pushdown, "removable", lambda cte, atom: None)


def test_fact_removers_are_driver_phases():
    phases = {phase.name for phase in build_optimization_rule_plan()}
    assert set(REMOVERS) <= phases
    assert set(FACT_REMOVERS) == {"strip_redundant_not_null"}


def test_contract_holds():
    assert CONFIG.optimizations.enforce_fixpoint_contract
    sql = _sql()
    assert sql.count("is not null") == 1


def test_ungated_pushdown_breaks_contract(monkeypatch: pytest.MonkeyPatch):
    """`Fixpoint.ungated_breaks_contract`, caught at the phase that adds."""
    _ungate(monkeypatch)
    with pytest.raises(OptimizationNonConvergence) as err:
        _sql()
    assert "predicate_pushdown" in str(err.value)
    assert "strip_redundant_not_null drops it" in str(err.value)


def test_ungated_pushdown_cycles(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
):
    """`Fixpoint.ungated_cycles`: unchecked, the two rules run to the pass cap."""
    _ungate(monkeypatch)
    monkeypatch.setattr(CONFIG.optimizations, "enforce_fixpoint_contract", False)
    with caplog.at_level(logging.WARNING):
        _sql(NULL_KEYED_SCANS, SCALED_QUERY)
    assert "MAX_OPTIMIZATION_PASSES" in caplog.text


def test_nested_row_grains_once_per_concept(monkeypatch: pytest.MonkeyPatch):
    """Each x_i reads x_{i-1} and x_{i-2}: the lineage has exponentially many
    paths but one row set per concept, so one grain each."""
    calls: list[int] = []
    keyed = roots._keyed_grain
    for module in (roots, rollups):
        monkeypatch.setattr(
            module, "_keyed_grain", lambda *a, **k: calls.append(1) or keyed(*a, **k)
        )
    n = 16
    lines = [
        "key id int;",
        "property id.x0 float;",
        "property id.x1 float;",
        "datasource t (id: id, x0: x0, x1: x1) grain (id) address t;",
        *(f"auto x{i} <- x{i - 1} + x{i - 2};" for i in range(2, n)),
    ]
    env = Environment()
    env.parse("\n".join(lines))
    Dialects.DUCK_DB.default_executor(environment=env).generate_sql(
        f"select id, x{n - 1};"
    )
    assert len(calls) <= n


def test_grain_reads_determinants_once(monkeypatch: pytest.MonkeyPatch):
    env = Environment()
    env.parse(
        "key id int;\n"
        + "\n".join(f"property id.p{i} int;" for i in range(40))
        + "\ndatasource t (id: id, "
        + ", ".join(f"p{i}: p{i}" for i in range(40))
        + ") grain (id) address t;"
    )
    built = env.materialize_for_select()
    concepts = [built.concepts["local.id"]] + [
        built.concepts[f"local.p{i}"] for i in range(40)
    ]
    calls: list[int] = []
    collect = build_concept.concept_collection_equivalent_addresses
    monkeypatch.setattr(
        build_concept,
        "concept_collection_equivalent_addresses",
        lambda c: calls.append(1) or collect(c),
    )
    assert build_concept.BuildGrain.from_concepts(concepts).components == {"local.id"}
    assert len(calls) == 1


@pytest.mark.parametrize(
    "query",
    [
        "select tree_id, species, count_distinct(tag) by species as v0 where species in ('Acer', 'Ulmus') having (max(height) by city, species != 3 and species != 'Tilia') and min(height) by city, species = 6;",
        "select tree_id, species, max(height) by city, species as v0 where city = 'B' having (v0 > 6 and count(tree_id) by city, species <= 6) and sum(height) by city, tree_form = 10;",
        "select city, species, tree_form, max(height) as v0 having (v0 != 8 and species != 'Tilia') and species != 'Tilia';",
        "select tree_id, count(tree_id ? not (tag = 'x')) as v0, max(height) by tree_form as v1 where (height is not null and (city = 'B' or city in ('B')));",
        "select tree_form, min(max(height) by tree_form) as v0, sum(max(height) by city, tree_form) as v1, count(min(height) by city, species) as v2 where count_distinct(tag) by city, tree_form - max(height) by * < 2 having (tree_form is null and tree_form = 'broadleaf') and tree_form is null;",
    ],
)
def test_held_conjunction_is_not_pushed_again(query: str):
    """`Fixpoint.conjunction_reported_as_new`: a parenthesized conjunction whose
    atoms a parent holds, an atom a parent holds inside its own parentheses,
    and a parenthesized disjunction a parent holds whole all settle."""
    from tests.discovery.test_rollup_resolution_laws import BASE, SUMMARY

    executor = Dialects.DUCK_DB.default_executor()
    executor.parse_text(BASE + SUMMARY)
    assert executor.generate_sql(query)[-1]
