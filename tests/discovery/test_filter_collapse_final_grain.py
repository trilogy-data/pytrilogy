"""`count(tree_id ? rank_v = 1)` by `ecoregion_id` reads trees paired with
the unnested `native_ecoregions` of their species. A list may repeat an
element, so the planner dedups the pairs at `(ecoregion_id, tree_id)` before
counting, and the filter collapses (`MAX(CASE ...)`) at that grain.
`MergeIrrelevantGroupBy` once fused the dedup into the count on the pairs'
declared grain alone, which counted a tree once per repeat; it now asks the
planner's identity proof (`rows_identity_at`), so the collapse is decided at
the grain the plan gave it (seam 48)."""

import pytest

from trilogy import Dialects
from trilogy.core.models.environment.environment import Environment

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
query '''select 'a' species, A_LIST native_ecoregions union all select 'b', [2, 3]
union all select 'c', [3] ''';
"""


@pytest.mark.parametrize("a_list", ["[1, 2, 3]", "[1, 1, 2, 3]"])
def test_a_filtered_count_over_unnested_pairs_counts_each_tree_once(a_list):
    executor = Dialects.DUCK_DB.default_executor(environment=Environment())
    executor.parse_text(MODEL.replace("A_LIST", a_list))
    sql = executor.generate_sql(
        "select ecoregion_id, count(tree_id ? rank_v = 1) as m order by ecoregion_id;"
    )[-1]
    assert executor.execute_raw_sql(sql).fetchall() == [(1, 2), (2, 2), (3, 2)]
