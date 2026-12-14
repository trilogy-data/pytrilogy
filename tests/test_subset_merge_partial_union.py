"""`merge x into ~key` keeps keys with no facts when the fact is a union of
partial datasources, as binding `~key` on each arm does (issue 1298)."""

import pytest

from trilogy import Dialects

MODEL = """
key org_id int;
root datasource orgs (id: org_id) grain (org_id)
query '''select 1 id union all select 2 union all select 3''';

key job_id int;
property job_id.job_org int;
property job_id.shard enum<string>['a', 'b'];

root partial datasource jobs_a (id: job_id, org: {col}, shard: shard)
grain (job_id) complete where shard = 'a'
query '''select 10 id, 1 org, 'a' shard''';

root partial datasource jobs_b (id: job_id, org: {col}, shard: shard)
grain (job_id) complete where shard = 'b'
query '''select 20 id, 2 org, 'b' shard''';

{merge}
"""


@pytest.mark.parametrize(
    "col,merge",
    [
        ("job_org", "merge job_org into ~org_id;"),
        ("~job_org", "merge job_org into ~org_id;"),
        ("~org_id", ""),
    ],
)
def test_subset_merge_over_partial_union_keeps_unmatched_keys(col: str, merge: str):
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(MODEL.format(col=col, merge=merge))
    rows = executor.execute_text(
        "select org_id, count(job_id) as jobs order by org_id asc;"
    )[-1].fetchall()
    assert [tuple(r) for r in rows] == [(1, 1), (2, 1), (3, 0)]


def test_subset_merge_over_partial_union_marks_arm_column_partial():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(
        MODEL.format(col="job_org", merge="merge job_org into ~org_id;")
    )
    build = executor.environment.materialize_for_select()
    for name in ("jobs_a", "jobs_b"):
        assert build.datasources[name].column_level_partial_addresses == {
            "local.org_id"
        }


def test_equal_merge_over_partial_union_stays_inner():
    executor = Dialects.DUCK_DB.default_executor()
    executor.execute_text(
        MODEL.format(col="job_org", merge="merge job_org into org_id;")
    )
    build = executor.environment.materialize_for_select()
    assert not build.datasources["jobs_a"].column_level_partial_addresses
