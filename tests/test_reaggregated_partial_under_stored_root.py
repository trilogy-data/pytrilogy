"""A statement computes a coarser aggregate (`count(x) by *`) by re-aggregating
a finer demanded partial of it (`count(x) by g`). That is a sourcing election
(`BuildEnvironment.partial_sources`): every copy of the concept keeps its
authored lineage, and the passes that walk what the plan reads follow the
election together (#926)."""

import pytest

from trilogy import Dialects, Environment
from trilogy.core.models.build_environment import BuildEnvironment
from trilogy.core.processing.aggregate_rollup import elect_partials
from trilogy.core.processing.utility import walk_lineage
from trilogy.core.processing.v4_helper.materialized_rollups import _nested_row_grains
from trilogy.execution.state.isolation import hidden_datasources

MODEL = """
key id int;
key g string;
property id.x float;
property g.region string;
auto part <- {agg}(x) by g;
auto whole <- {agg}(x) by {coarse};
auto level <- case when part > 8 then 'g' else 'all' end;
auto scaled <- whole * 2;
root datasource rows (id: id, g: g, x: x) grain (id) address rows;
root datasource groups (g: g, region: region) grain (g) address groups;
datasource levels (g: g, level: level) grain (g) address levels;
"""

SETUP = [
    (
        "CREATE TABLE rows AS SELECT i AS id, 'g' || (i % 7 % 4) AS g,"
        " ((i * 7) % 11)::DOUBLE AS x FROM range(40) t(i)"
    ),
    (
        "CREATE TABLE groups AS SELECT * FROM (VALUES ('g0', 'n'), ('g1', 'n'),"
        " ('g2', 's'), ('g3', 's')) t(g, region)"
    ),
]

QUERIES = [
    "select g, level, scaled order by g asc;",
    "select g, case when level = 'g' then whole else 0 end -> v order by g asc;",
    "select g, level, whole + 1 -> w order by g asc;",
    "select level, max(scaled) -> m order by level asc;",
]

AGGREGATES = ["count", "sum", "min", "max"]
COARSE = ["*", "region"]


def _executor(agg: str, coarse: str):
    ex = Dialects.DUCK_DB.default_executor(environment=Environment())
    for sql in SETUP:
        ex.execute_raw_sql(sql)
    ex.parse_text(MODEL.format(agg=agg, coarse=coarse))
    ex.update_datasource(ex.environment.datasources["levels"])
    return ex


def _rows(ex, query: str) -> list[tuple]:
    return [
        tuple(round(float(v), 6) if isinstance(v, (int, float)) else v for v in row)
        for row in ex.execute_text(query)[-1].fetchall()
    ]


@pytest.mark.parametrize("coarse", COARSE)
@pytest.mark.parametrize("agg", AGGREGATES)
@pytest.mark.parametrize("query", QUERIES)
def test_stored_root_over_rolled_partial_matches_recompute(
    query: str, agg: str, coarse: str
):
    ex = _executor(agg, coarse)
    stored = _rows(ex, query)
    with hidden_datasources(ex.environment, ["levels"]):
        recomputed = _rows(ex, query)
    assert stored == recomputed
    assert stored


@pytest.mark.parametrize("agg", AGGREGATES)
@pytest.mark.parametrize("stored", [True, False])
def test_by_region_value_beside_a_by_group_value(agg: str, stored: bool):
    """#929: `scaled` is a value of the region over an aggregate by it, `level`
    one of the group: the plan claimed the first could be widened to `g` and
    joined them on nothing."""
    ex = _executor(agg, "region")
    want = ex.execute_raw_sql(f"""
        with p as (select g, {agg}(x) as part from rows group by 1),
        w as (select region, {agg}(x) as whole from rows join groups using (g)
              group by 1)
        select p.g, case when part > 8 then 'g' else 'all' end, whole * 2
        from p join groups using (g) join w using (region) order by 1""").fetchall()
    query = "select g, level, scaled order by g asc;"
    with hidden_datasources(ex.environment, [] if stored else ["levels"]):
        assert _rows(ex, query) == [(g, lv, round(float(v), 6)) for g, lv, v in want]


@pytest.mark.parametrize("coarse", COARSE)
@pytest.mark.parametrize("agg", AGGREGATES)
def test_row_grains_cover_every_resolved_lineage_concept(agg: str, coarse: str):
    ex = _executor(agg, coarse)
    env = ex.environment
    build_env: BuildEnvironment = env.materialize_for_select()
    whole = build_env.concepts["local.whole"]
    scaled = build_env.concepts["local.scaled"]
    part = build_env.concepts["local.part"]
    level = build_env.concepts["local.level"]
    authored = whole.lineage
    build_env.partial_sources = elect_partials(
        [level, scaled, part], build_env.concepts, build_env.datasources.values()
    )
    assert build_env.partial_sources == {whole.address: part}
    assert build_env.concepts[whole.address].lineage is authored
    mandatory = [build_env.concepts["local.g"], level, scaled]
    roots = {level.address}
    rows = _nested_row_grains(mandatory, roots, build_env)
    reached = walk_lineage(
        mandatory,
        descend=lambda c: c.address not in roots,
        resolve=lambda c: build_env.concepts.get(c.address) or c,
        partials=build_env.partial_sources,
    )
    assert {c.address for c in reached} <= rows.keys()
    assert {whole.address, part.address} <= rows.keys()


@pytest.mark.parametrize("coarse", COARSE)
@pytest.mark.parametrize("agg", AGGREGATES)
def test_reaggregation_plans_without_rewriting_a_concept(agg: str, coarse: str):
    ex = _executor(agg, coarse)
    query = "select g, part, whole order by g asc;"
    with hidden_datasources(ex.environment, ["levels"]):
        processed = ex.parse_text(query)[-1]
        sql = ex.generate_sql(query)[-1]
    reagg = "sum" if agg in ("count", "sum") else agg
    assert f'{reagg}("' in sql and '"part")' in sql, sql
    assert sql.count('"rows"."x"') == 1, sql
    planned = [
        column
        for cte in processed.ctes
        for column in cte.output_columns
        if column.address == "local.whole"
    ]
    assert planned
    for column in planned:
        function = column.lineage.function
        assert function.operator.value == agg
        assert [c.address for c in function.concept_arguments] == ["local.x"]


ROUNDS_MODEL = """
key id int;
key g string;
property id.x float;
auto r0_part <- count(x) by g;
auto r0_whole <- count(x) by *;
auto r0_level <- case when r0_part > 9 then 'g' else 'all' end;
auto r0_share <- r0_part / r0_whole;
auto kept <- x ? x * r0_whole < 300;
auto r1_part <- count(kept) by g;
auto r1_whole <- count(kept) by *;
auto r1_level <- case when r0_level = 'g' and r1_part > 5 then 'g' else 'all' end;
auto r1_share <- r1_part / r1_whole;
root datasource rows (id: id, g: g, x: x) grain (id) address rows;
datasource r0_round (g: g, level: r0_level, share: r0_share) grain (g) address r0_round;
datasource r1_round (g: g, level: r1_level, share: r1_share) grain (g) address r1_round;
datasource fits (g: g, r0_level: r0_level, r1_level: r1_level, r1_share: r1_share, r1_whole: r1_whole)
    grain (g) address fits;
"""


def test_build_chain_over_stored_rounds_plans_and_matches():
    ex = Dialects.DUCK_DB.default_executor(environment=Environment())
    ex.execute_raw_sql(SETUP[0])
    ex.parse_text(ROUNDS_MODEL)
    env = ex.environment
    order = ["r0_round", "r1_round", "fits"]
    for i, name in enumerate(order):
        with hidden_datasources(env, order[i + 1 :]):
            ex.update_datasource(env.datasources[name])
    query = "select g, r0_level, r1_level, r1_share, r1_whole order by g asc;"
    with hidden_datasources(env, ["fits"]):
        stored = _rows(ex, query)
    with hidden_datasources(env, order):
        recomputed = _rows(ex, query)
    assert stored == recomputed
    assert len(stored) == 4
