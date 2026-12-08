from google.cloud.bigquery.job import QueryJob

from trilogy import Dialects
from trilogy.dialect.bigquery_engine import BigQueryConnection
from trilogy.dialect.bigquery_profile import (
    BigQueryProfiler,
    bigquery_profile,
    stage_tree,
)
from trilogy.dialect.profile import profiler_for


def stage(sid: str, name: str, inputs=(), read=None, written=None, source=None):
    steps = [{"kind": "READ", "substeps": [f"FROM {source} AS t"] if source else []}]
    return {
        "id": sid,
        "name": name,
        "inputStages": list(inputs),
        "recordsRead": read,
        "recordsWritten": written,
        "slotMs": "12",
        "startMs": "1000",
        "endMs": "1030",
        "status": "COMPLETE",
        "steps": [*steps, {"kind": "WRITE", "substeps": []}],
    }


PLAN = [
    stage("0", "S00: Input", read="2880404", written="975", source="p.d.store_sales"),
    stage("1", "S01: Input", read="18000", written="39", source="p.d.item"),
    stage("2", "S02: Join+", ["0", "1"], read="1014", written="975"),
    stage("3", "S03: Output", ["2"], read="975", written="89"),
]

RESOURCE = {
    "jobReference": {"jobId": "job_1", "location": "US"},
    "statistics": {
        "creationTime": "900",
        "startTime": "1000",
        "endTime": "1400",
        "query": {
            "queryPlan": PLAN,
            "totalBytesProcessed": "1048576",
            "totalBytesBilled": "10485760",
            "totalSlotMs": "48",
            "cacheHit": False,
            "statementType": "SELECT",
        },
    },
}


class FakeClient:
    project = "p"


def finished_job(resource: dict) -> QueryJob:
    return QueryJob.from_api_repr(
        {"configuration": {"query": {"query": "select 1"}}, **resource}, FakeClient()
    )


def test_stages_form_a_tree_from_the_output():
    (output,) = stage_tree(PLAN)
    assert output.operator_type == "Output" and output.rows_out == 89
    (join,) = output.children
    assert [c.source for c in join.children] == ["p.d.store_sales", "p.d.item"]
    assert join.cpu_ns == 12_000_000
    assert join.attributes == {
        "steps": "READ,WRITE",
        "status": "COMPLETE",
        "duration_ms": "30",
    }


def test_a_stage_feeding_two_is_counted_once():
    plan = [
        stage("0", "S00: Input", read="10", written="10"),
        stage("1", "S01: Aggregate", ["0"], written="1"),
        stage("2", "S02: Join", ["0", "1"], written="10"),
    ]
    (root,) = stage_tree(plan)
    assert [c.name for c in root.children] == ["S01: Aggregate"]
    assert [c.name for c in root.children[0].children] == ["S00: Input"]


def test_job_statistics():
    profile = bigquery_profile(RESOURCE)
    assert profile.rows_in == 2880404 + 18000
    assert profile.rows_out == 89 and profile.rows_written is None
    assert profile.attributes == {
        "bigquery.job_id": "job_1",
        "bigquery.location": "US",
        "bigquery.statement_type": "SELECT",
        "bigquery.cache_hit": False,
        "bigquery.bytes_processed": 1048576,
        "bigquery.bytes_billed": 10485760,
        "bigquery.slot_ms": 48,
        "bigquery.total_time_ns": 400_000_000,
        "bigquery.queued_time_ns": 100_000_000,
    }


def test_dml_reports_rows_written():
    query = {"statementType": "INSERT", "numDmlAffectedRows": "7", "queryPlan": PLAN}
    profile = bigquery_profile({"statistics": {"query": query}})
    assert profile.rows_written == 7 and profile.rows_out is None


def test_a_cached_result_has_no_plan():
    query = {"cacheHit": True, "totalBytesProcessed": "0"}
    profile = bigquery_profile({"statistics": {"query": query}})
    assert profile.operators == [] and profile.rows_in is None
    assert profile.attributes["bigquery.cache_hit"] is True


def test_profiler_reads_the_last_job_once():
    connection = BigQueryConnection(client=None)
    profiler = BigQueryProfiler()
    assert profiler.enable(connection)
    connection.last_job = finished_job(RESOURCE)
    profile = profiler.last_profile(connection)
    assert profile is not None and profile.rows_out == 89
    assert profile.attributes["bigquery.slot_ms"] == 48
    assert profiler.last_profile(connection) is None


def test_create_table_as_select_reports_its_output_as_written():
    query = {"statementType": "CREATE_TABLE_AS_SELECT", "queryPlan": PLAN}
    profile = bigquery_profile({"statistics": {"query": query}})
    assert profile.rows_written == 89 and profile.rows_out is None


def test_other_connections_are_not_profiled():
    profiler = BigQueryProfiler()
    assert not profiler.enable(object())  # type: ignore[arg-type]
    assert profiler.last_profile(object()) is None  # type: ignore[arg-type]
    assert isinstance(profiler_for(Dialects.BIGQUERY), BigQueryProfiler)
