"""A filter virtual collapses (`MAX(CASE ...)`) in a grouping CTE only at the
grain that CTE ends with. `MergeIrrelevantGroupBy` folds the
`(ecoregion_id, tree_id)` dedup under `count(tree_id ? rank_v = 1)` into the
aggregate, re-graining it to `ecoregion_id`: there the filter is the count's
argument, not a value of the grain, so a collapse decided at the dedup's grain
would count each ecoregion as one flagged tree."""

from trilogy import Dialects
from trilogy.core.models.environment import Environment

MODEL = """
key tree_id int;
key species string;
key ecoregion_id int;
datasource trees (tree_id, species) grain (tree_id)
query '''select 1 tree_id, 'a' species union all select 2, 'a'
union all select 3, 'b' union all select 4, 'c' union all select 5, 'b' ''';
datasource eco (ecoregion_id) grain (ecoregion_id)
query '''select 1 ecoregion_id union all select 2 union all select 3 ''';
auto rank_v <- min(ecoregion_id) by species;
property species.native_ecoregions list<int>;
auto tree_eco_region <- unnest(native_ecoregions);
merge tree_eco_region into ecoregion_id;
datasource enrich (species, native_ecoregions) grain (species)
query '''select 'a' species, [1, 2, 3] native_ecoregions union all select 'b', [2, 3]
union all select 'c', [3] ''';
"""


def test_a_filter_regrained_under_its_count_is_counted_not_collapsed():
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(MODEL)
    sql = executor.generate_sql(
        "select ecoregion_id, count(tree_id ? rank_v = 1) as m order by ecoregion_id;"
    )[-1]
    assert "max(CASE" not in sql, sql
    assert executor.execute_raw_sql(sql).fetchall() == [(1, 2), (2, 2), (3, 2)]
